package linearizability

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type proxyLink struct {
	lis        net.Listener
	target     string
	delayNanos atomic.Int64

	mu      sync.Mutex
	blocked bool
	closed  bool
	conns   map[net.Conn]struct{}
	wg      sync.WaitGroup
}

func newProxyLink(target string) (*proxyLink, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	pl := &proxyLink{
		lis:    lis,
		target: target,
		conns:  make(map[net.Conn]struct{}),
	}
	pl.wg.Add(1)
	go pl.acceptLoop()
	return pl, nil
}

func (p *proxyLink) addr() string {
	return p.lis.Addr().String()
}

func (p *proxyLink) setDelay(d time.Duration) {
	p.delayNanos.Store(d.Nanoseconds())
}

func (p *proxyLink) setBlocked(blocked bool) {
	p.mu.Lock()
	p.blocked = blocked
	var active []net.Conn
	if blocked {
		active = make([]net.Conn, 0, len(p.conns))
		for c := range p.conns {
			active = append(active, c)
		}
	}
	p.mu.Unlock()

	for _, c := range active {
		closeQuietly(c)
	}
}

func (p *proxyLink) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.blocked = true
	active := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		active = append(active, c)
	}
	p.mu.Unlock()

	closeQuietly(p.lis)
	for _, c := range active {
		closeQuietly(c)
	}
	p.wg.Wait()
}

func (p *proxyLink) acceptLoop() {
	defer p.wg.Done()
	for {
		clientConn, err := p.lis.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.closed || p.blocked {
			p.mu.Unlock()
			closeQuietly(clientConn)
			continue
		}
		p.wg.Add(1)
		p.mu.Unlock()

		go p.bridge(clientConn)
	}
}

func (p *proxyLink) bridge(clientConn net.Conn) {
	defer p.wg.Done()

	upstreamConn, err := net.DialTimeout("tcp", p.target, 500*time.Millisecond)
	if err != nil {
		closeQuietly(clientConn)
		return
	}

	p.mu.Lock()
	if p.closed || p.blocked {
		p.mu.Unlock()
		closeQuietly(clientConn)
		closeQuietly(upstreamConn)
		return
	}
	p.conns[clientConn] = struct{}{}
	p.conns[upstreamConn] = struct{}{}
	p.mu.Unlock()

	defer func() {
		p.mu.Lock()
		delete(p.conns, clientConn)
		delete(p.conns, upstreamConn)
		p.mu.Unlock()
		closeQuietly(clientConn)
		closeQuietly(upstreamConn)
	}()

	var copyWG sync.WaitGroup
	copyWG.Add(1)
	go func() {
		defer copyWG.Done()
		if copyErr := p.copyStream(upstreamConn, clientConn); copyErr != nil {
			closeQuietly(upstreamConn)
		}
		closeQuietly(upstreamConn)
	}()

	if copyErr := p.copyStream(clientConn, upstreamConn); copyErr != nil {
		closeQuietly(clientConn)
	}
	closeQuietly(clientConn)
	copyWG.Wait()
}

func (p *proxyLink) copyStream(dst net.Conn, src net.Conn) error {
	buf := make([]byte, 32*1024)
	for {
		n, rerr := src.Read(buf)
		if n > 0 {
			if d := time.Duration(p.delayNanos.Load()); d > 0 {
				time.Sleep(d)
			}
			_, werr := dst.Write(buf[:n])
			if werr != nil {
				return werr
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return nil
			}
			return rerr
		}
	}
}

func closeQuietly(c io.Closer) {
	if c == nil {
		return
	}
	if err := c.Close(); err != nil {
		return
	}
}

// tcpProxyMesh interposes a dedicated TCP forwarder for every directed (src -> dst)
// peer edge so tests can inject symmetric or asymmetric network partitions cleanly.
type tcpProxyMesh struct {
	ids       []string
	realAddrs map[string]string
	links     map[string]map[string]*proxyLink
}

func newTCPProxyMesh(t *testing.T, ids []string, realAddrs map[string]string) *tcpProxyMesh {
	t.Helper()
	links := make(map[string]map[string]*proxyLink, len(ids))
	for _, src := range ids {
		links[src] = make(map[string]*proxyLink, len(ids)-1)
		for _, dst := range ids {
			if src == dst {
				continue
			}
			pl, err := newProxyLink(realAddrs[dst])
			require.NoError(t, err)
			links[src][dst] = pl
		}
	}
	m := &tcpProxyMesh{
		ids:       append([]string(nil), ids...),
		realAddrs: realAddrs,
		links:     links,
	}
	t.Cleanup(m.Close)
	return m
}

// PeersFor returns the --peers flag values for srcNode routed through its outbound proxies.
func (m *tcpProxyMesh) PeersFor(srcNode string) []string {
	peers := make([]string, 0, len(m.ids))
	for _, dst := range m.ids {
		if dst == srcNode {
			peers = append(peers, fmt.Sprintf("%s=%s", dst, m.realAddrs[dst]))
			continue
		}
		peers = append(peers, fmt.Sprintf("%s=%s", dst, m.links[srcNode][dst].addr()))
	}
	return peers
}

// Isolate cuts all inbound and outbound peer traffic for targetID.
func (m *tcpProxyMesh) Isolate(targetID string) {
	for _, src := range m.ids {
		for _, dst := range m.ids {
			if src == dst {
				continue
			}
			if src == targetID || dst == targetID {
				m.links[src][dst].setBlocked(true)
			}
		}
	}
}

// Heal restores connectivity on all peer edges.
func (m *tcpProxyMesh) Heal() {
	for _, src := range m.ids {
		for _, dst := range m.ids {
			if src == dst {
				continue
			}
			m.links[src][dst].setBlocked(false)
		}
	}
}

// SetDelay applies a symmetric forwarding delay across all peer edges.
func (m *tcpProxyMesh) SetDelay(d time.Duration) {
	for _, src := range m.ids {
		for _, dst := range m.ids {
			if src == dst {
				continue
			}
			m.links[src][dst].setDelay(d)
		}
	}
}

// Close shuts down every proxy listener and active forwarded connection.
func (m *tcpProxyMesh) Close() {
	for _, src := range m.ids {
		for _, dst := range m.ids {
			if src == dst {
				continue
			}
			if pl := m.links[src][dst]; pl != nil {
				pl.close()
			}
		}
	}
}

func TestTCPProxyMeshSymmetricPartition(t *testing.T) {
	t.Parallel()

	ids := []string{"n1", "n2", "n3"}
	realAddrs := make(map[string]string, len(ids))
	listeners := make(map[string]net.Listener, len(ids))
	var srvWG sync.WaitGroup
	for _, id := range ids {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		listeners[id] = lis
		realAddrs[id] = lis.Addr().String()
		srvWG.Add(1)
		go func(l net.Listener, tag string) {
			defer srvWG.Done()
			for {
				c, accErr := l.Accept()
				if accErr != nil {
					return
				}
				if _, wErr := fmt.Fprintf(c, "ok:%s\n", tag); wErr != nil {
					closeQuietly(c)
					continue
				}
				closeQuietly(c)
			}
		}(lis, id)
	}
	t.Cleanup(func() {
		for _, l := range listeners {
			closeQuietly(l)
		}
		srvWG.Wait()
	})

	mesh := newTCPProxyMesh(t, ids, realAddrs)

	checkEdge := func(src, dst string) bool {
		c, err := net.DialTimeout("tcp", mesh.links[src][dst].addr(), 200*time.Millisecond)
		if err != nil {
			return false
		}
		defer closeQuietly(c)
		if dErr := c.SetReadDeadline(time.Now().Add(200 * time.Millisecond)); dErr != nil {
			return false
		}
		buf := make([]byte, 32)
		n, rErr := c.Read(buf)
		return rErr == nil && n > 0
	}

	require.True(t, checkEdge("n1", "n2"))
	require.True(t, checkEdge("n2", "n1"))
	require.True(t, checkEdge("n2", "n3"))

	mesh.Isolate("n1")
	require.False(t, checkEdge("n1", "n2"))
	require.False(t, checkEdge("n2", "n1"))
	require.False(t, checkEdge("n1", "n3"))
	require.False(t, checkEdge("n3", "n1"))
	require.True(t, checkEdge("n2", "n3"))
	require.True(t, checkEdge("n3", "n2"))

	mesh.Heal()
	require.True(t, checkEdge("n1", "n2"))
	require.True(t, checkEdge("n2", "n1"))
}
