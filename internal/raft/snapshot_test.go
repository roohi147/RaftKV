package raft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/clock"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/transport"
	"github.com/roohi147/raftkv/internal/wal"
)

type diskNode struct {
	dir     string
	wal     *wal.WAL
	snaps   *snapshot.Store
	storage *WALStorage
	node    *Node
	applyCh chan ApplyMsg
	applied *appliedLog
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func openDiskNode(
	t *testing.T,
	dir string,
	id string,
	members []snapshot.Member,
	net *transport.SimNet,
	segSize int64,
	seed int64,
) *diskNode {
	t.Helper()

	w, rec, err := wal.Open(wal.Options{
		Dir:         filepath.Join(dir, "wal"),
		SegmentSize: segSize,
		SyncPolicy:  wal.SyncAlways,
	})
	require.NoError(t, err)

	snaps, err := snapshot.NewStore(filepath.Join(dir, "snap"), 2, nil)
	require.NoError(t, err)

	ws, err := NewWALStorage(w, rec, snaps)
	require.NoError(t, err)

	fwd := &lateHandler{}
	tr := net.Register(id, fwd)
	for _, m := range members {
		if m.ID != id {
			tr.AddPeer(m.ID, m.ID)
		}
	}

	applyCh := make(chan ApplyMsg, 256)
	n, err := NewNode(Config{
		ID:                 id,
		Peers:              members,
		HeartbeatInterval:  12 * time.Millisecond,
		ElectionTimeoutMin: 65 * time.Millisecond,
		ElectionTimeoutMax: 130 * time.Millisecond,
		RPCTimeout:         35 * time.Millisecond,
		Seed:               seed,
		Clock:              clock.NewReal(),
		Transport:          tr,
		Storage:            ws,
		ApplyCh:            applyCh,
	})
	require.NoError(t, err)
	fwd.set(n)

	dn := &diskNode{
		dir:     dir,
		wal:     w,
		snaps:   snaps,
		storage: ws,
		node:    n,
		applyCh: applyCh,
		applied: newAppliedLog(),
		stopCh:  make(chan struct{}),
	}
	dn.wg.Add(1)
	go func() {
		defer dn.wg.Done()
		for {
			select {
			case msg := <-applyCh:
				if msg.CommandValid {
					dn.applied.record(msg)
				}
			case <-dn.stopCh:
				return
			}
		}
	}()
	n.Start()
	return dn
}

func (d *diskNode) close(t *testing.T) {
	t.Helper()
	d.node.Stop()
	close(d.stopCh)
	d.wg.Wait()
	require.NoError(t, d.storage.Close())
}

func TestPersistenceAcrossRestarts(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", RaftAddr: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", RaftAddr: "n3", Role: snapshot.MemberVoter},
	}
	dirs := map[string]string{
		"n1": t.TempDir(),
		"n2": t.TempDir(),
		"n3": t.TempDir(),
	}

	net := transport.NewSimNet(seed, nil)
	defer net.Close()

	nodes := make(map[string]*diskNode, 3)
	for i, id := range ids {
		nodes[id] = openDiskNode(t, dirs[id], id, members, net, 4096, seed+int64(i+1)*19)
	}
	defer func() {
		for _, dn := range nodes {
			if dn != nil {
				dn.close(t)
			}
		}
	}()

	waitDiskLeader := func() string {
		var lid string
		require.Eventually(t, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			count := 0
			for _, id := range ids {
				st, err := nodes[id].node.Status(ctx)
				if err == nil && st.Role == RoleLeader {
					count++
					lid = id
				}
			}
			return count == 1
		}, 4*time.Second, 10*time.Millisecond)
		return lid
	}

	leader := waitDiskLeader()
	var committedIdx uint64
	for i := range 6 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		idx, _, err := nodes[leader].node.Propose(ctx, wal.EntryNormal, []byte(fmt.Sprintf("persist-%d", i)))
		cancel()
		require.NoError(t, err)
		committedIdx = idx
	}

	require.Eventually(t, func() bool {
		for _, id := range ids {
			if _, ok := nodes[id].applied.get(committedIdx); !ok {
				return false
			}
		}
		return true
	}, 3*time.Second, 10*time.Millisecond)

	// Record each node's term and close all nodes to simulate full cluster restart.
	prevTerms := make(map[string]uint64, 3)
	for _, id := range ids {
		st, err := nodes[id].node.Status(context.Background())
		require.NoError(t, err)
		prevTerms[id] = st.Term
		nodes[id].close(t)
		nodes[id] = nil
	}

	// Reopen all nodes from their WAL directories.
	for i, id := range ids {
		nodes[id] = openDiskNode(t, dirs[id], id, members, net, 4096, seed+int64(i+1)*29)
		st, err := nodes[id].node.Status(context.Background())
		require.NoError(t, err)
		require.GreaterOrEqual(t, st.Term, prevTerms[id])
		require.GreaterOrEqual(t, st.LastLogIndex, committedIdx)
	}

	// Verify restarted nodes re-applied persisted committed entries up to committedIdx.
	require.Eventually(t, func() bool {
		for _, id := range ids {
			if _, ok := nodes[id].applied.get(committedIdx); !ok {
				return false
			}
		}
		return true
	}, 3*time.Second, 10*time.Millisecond)

	// Propose a new command after restart.
	leader2 := waitDiskLeader()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	idx2, _, err := nodes[leader2].node.Propose(ctx, wal.EntryNormal, []byte("after-restart"))
	cancel()
	require.NoError(t, err)
	require.Greater(t, idx2, committedIdx)
}

func TestSnapshotCompactionAndWALSegmentDeletion(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	dir := t.TempDir()
	members := []snapshot.Member{{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter}}
	net := transport.NewSimNet(seed, nil)
	defer net.Close()

	// Single-node disk cluster with small WAL segment size (220 bytes) to force rotation.
	dn := openDiskNode(t, dir, "n1", members, net, 220, seed)
	closedEarly := false
	defer func() {
		if !closedEarly {
			dn.close(t)
		}
	}()

	require.Eventually(t, func() bool {
		st, err := dn.node.Status(context.Background())
		return err == nil && st.Role == RoleLeader
	}, 2*time.Second, 10*time.Millisecond)

	var lastIdx uint64
	for i := range 24 {
		idx, _, err := dn.node.Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("val-%02d-padding-bytes", i)))
		require.NoError(t, err)
		lastIdx = idx
	}
	require.Eventually(t, func() bool {
		_, ok := dn.applied.get(lastIdx)
		return ok
	}, 2*time.Second, 10*time.Millisecond)

	segsBefore := dn.wal.SegmentFiles()
	require.Greater(t, len(segsBefore), 3)

	// Compact up to lastIdx - 3 so multiple closed segments are deleted while tail remains.
	snapIdx := lastIdx - 3
	snapBody := []byte("kv-snapshot-at-compaction")
	require.NoError(t, dn.node.Snapshot(context.Background(), snapIdx, snapBody))

	segsAfter := dn.wal.SegmentFiles()
	require.Less(t, len(segsAfter), len(segsBefore))

	// Restart node from disk and verify snapshot + tail WAL entries recover cleanly.
	dn.close(t)
	closedEarly = true

	dn2 := openDiskNode(t, dir, "n1", members, net, 220, seed+1)
	defer dn2.close(t)

	st, err := dn2.node.Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, lastIdx, st.LastLogIndex)
	require.GreaterOrEqual(t, st.CommitIndex, lastIdx)

	// Tail entries after snapIdx should be replayed into ApplyCh.
	require.Eventually(t, func() bool {
		_, ok := dn2.applied.get(lastIdx)
		return ok
	}, 2*time.Second, 10*time.Millisecond)

	loadedSnap, err := dn2.snaps.LoadLatest()
	require.NoError(t, err)
	require.Equal(t, snapIdx, loadedSnap.Header.Index)
	require.Equal(t, snapBody, loadedSnap.Body)
}

func TestInstallSnapshotToLaggingFollower(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 8, 8)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)

	// Pick a follower and isolate it completely.
	var lagging string
	for _, id := range ids {
		if id != leader {
			lagging = id
			break
		}
	}
	c.net.Isolate(lagging)

	// Commit 25 entries on the remaining 2 nodes.
	var snapTargetIdx uint64
	for i := range 25 {
		idx, _ := c.proposeUntilSuccess(t, []byte(fmt.Sprintf("snap-entry-%02d", i)))
		if i == 19 {
			snapTargetIdx = idx
		}
	}

	var active []string
	for _, id := range ids {
		if id != lagging {
			active = append(active, id)
		}
	}
	c.waitAppliedOnAll(t, active, snapTargetIdx)

	// Trigger snapshot compaction on leader (discards entries <= snapTargetIdx).
	leaderNow, _ := c.waitLeader(t, active)
	snapPayload := []byte("full-state-at-snapTargetIdx")
	require.NoError(t, c.nodes[leaderNow].Snapshot(context.Background(), snapTargetIdx, snapPayload))

	// Watch lagging node's applyCh for SnapshotValid message after healing.
	// Note: buildRepCluster's collector drains applyCh; wrap/replace or verify via Store!
	c.net.Heal()

	// Propose a couple more entries after healing and verify lagging catches up cleanly.
	finalIdx, _ := c.proposeUntilSuccess(t, []byte("post-snapshot-entry"))
	c.waitAppliedOnAll(t, ids, finalIdx)

	// Verify lagging node's Storage received the snapshot and its status matches.
	_, snapGot, hasSnap, err := c.stores[lagging].Load()
	require.NoError(t, err)
	require.True(t, hasSnap)
	require.GreaterOrEqual(t, snapGot.Header.Index, snapTargetIdx)
	require.Equal(t, snapPayload, snapGot.Body)

	stLag, err := c.nodes[lagging].Status(context.Background())
	require.NoError(t, err)
	require.GreaterOrEqual(t, stLag.LastApplied, finalIdx)
}

func TestInstallSnapshotChunkedOverGRPC(t *testing.T) {
	t.Parallel()

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", Role: snapshot.MemberVoter},
	}

	stores := make(map[string]*MemStorage, 3)
	fwds := make(map[string]*lateHandler, 3)
	trans := make(map[string]*transport.GRPCTransport, 3)

	for _, id := range ids {
		stores[id] = NewMemStorage()
		fwds[id] = &lateHandler{}
		g, err := transport.NewGRPC(transport.GRPCOptions{ListenAddr: "127.0.0.1:0", Handler: fwds[id]})
		require.NoError(t, err)
		require.NoError(t, g.Start())
		t.Cleanup(func() { require.NoError(t, g.Stop()) })
		trans[id] = g
	}
	// Register n1 <-> n2 and n3 -> peers first; wire n1/n2 -> n3 only after both
	// voters compact so pre-compaction AppendEntries cannot catch n3 up.
	for _, id := range []string{"n1", "n2"} {
		for _, peer := range []string{"n1", "n2"} {
			if peer != id {
				trans[id].AddPeer(peer, trans[peer].Addr())
			}
		}
	}
	for _, peer := range []string{"n1", "n2"} {
		trans["n3"].AddPeer(peer, trans[peer].Addr())
	}

	// Start only n1 and n2 first so n3 lags completely behind compaction.
	nodes := make(map[string]*Node, 3)
	for _, id := range ids {
		n, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  30 * time.Millisecond,
			ElectionTimeoutMin: 200 * time.Millisecond,
			ElectionTimeoutMax: 400 * time.Millisecond,
			RPCTimeout:         100 * time.Millisecond,
			AppendTimeout:      100 * time.Millisecond,
			Clock:              clock.NewReal(),
			Transport:          trans[id],
			Storage:            stores[id],
		})
		require.NoError(t, err)
		if id != "n3" {
			fwds[id].set(n)
		}
		nodes[id] = n
	}

	nodes["n1"].Start()
	defer nodes["n1"].Stop()
	nodes["n2"].Start()
	defer nodes["n2"].Stop()

	var leaderNode *Node
	require.Eventually(t, func() bool {
		for _, id := range []string{"n1", "n2"} {
			st, err := nodes[id].Status(context.Background())
			if err == nil && st.Role == RoleLeader {
				leaderNode = nodes[id]
				return true
			}
		}
		return false
	}, 4*time.Second, 20*time.Millisecond)

	var snapIdx uint64
	for i := range 5 {
		idx, _, err := leaderNode.Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("grpc-%d", i)))
		require.NoError(t, err)
		snapIdx = idx
	}

	bigBody := make([]byte, transport.InstallSnapshotChunkSize+4096)
	for i := range bigBody {
		bigBody[i] = byte(i % 253)
	}
	// Compact both live voters so n3 always needs InstallSnapshot even if leadership moves.
	for _, id := range []string{"n1", "n2"} {
		require.Eventually(t, func() bool {
			st, stErr := nodes[id].Status(context.Background())
			return stErr == nil && st.CommitIndex >= snapIdx
		}, 4*time.Second, 20*time.Millisecond)
		require.NoError(t, nodes[id].Snapshot(context.Background(), snapIdx, bigBody))
	}

	// Now bring n3 online; wait past AppendTimeout before wiring peers so no pre-compaction
	// AppendEntries goroutine can slip through after AddPeer.
	time.Sleep(110 * time.Millisecond)
	fwds["n3"].set(nodes["n3"])
	nodes["n3"].Start()
	defer nodes["n3"].Stop()
	trans["n1"].AddPeer("n3", trans["n3"].Addr())
	trans["n2"].AddPeer("n3", trans["n3"].Addr())

	require.Eventually(t, func() bool {
		st3, err := nodes["n3"].Status(context.Background())
		return err == nil && st3.SnapshotIndex >= snapIdx
	}, 5*time.Second, 20*time.Millisecond)

	_, snapGot, hasSnap, err := stores["n3"].Load()
	require.NoError(t, err)
	require.True(t, hasSnap)
	require.Equal(t, bigBody, snapGot.Body)
}

func TestInstallSnapshotIgnoresStaleBelowCommitIndex(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 8, 8)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)
	var follower string
	for _, id := range ids {
		if id != leader {
			follower = id
			break
		}
	}

	var idx uint64
	for i := range 5 {
		proposed, _ := c.proposeUntilSuccess(t, []byte(fmt.Sprintf("keep-%d", i)))
		idx = proposed
	}
	c.waitAppliedOnAll(t, ids, idx)

	stBefore, err := c.nodes[follower].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(0), stBefore.SnapshotIndex)
	require.GreaterOrEqual(t, stBefore.CommitIndex, uint64(5))

	// Inject a stale snapshot whose LastIncludedIndex <= follower's commitIndex.
	resp, err := c.nodes[follower].HandleInstallSnapshot(context.Background(), &raftkvv1.InstallSnapshotRequest{
		Term:              stBefore.Term,
		LeaderId:          stBefore.LeaderID,
		LastIncludedIndex: 3,
		LastIncludedTerm:  1,
		Data:              []byte("stale-snapshot-body"),
		Done:              true,
	})
	require.NoError(t, err)
	require.Equal(t, stBefore.Term, resp.GetTerm())

	stAfter, err := c.nodes[follower].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(0), stAfter.SnapshotIndex)
	require.GreaterOrEqual(t, stAfter.CommitIndex, stBefore.CommitIndex)

	_, _, hasSnap, err := c.stores[follower].Load()
	require.NoError(t, err)
	require.False(t, hasSnap)
}

// throttledTCPProxy forwards TCP bytes at a bounded byte rate to simulate
// slow networks for real GRPCTransport snapshot streams without mocking Raft.
type throttledTCPProxy struct {
	lis        net.Listener
	targetAddr string
	chunkBytes int
	chunkDelay time.Duration
	mu         sync.Mutex
	conns      map[net.Conn]struct{}
	wg         sync.WaitGroup
	closed     atomic.Bool
}

func startThrottledTCPProxy(t *testing.T, targetAddr string, chunkBytes int, chunkDelay time.Duration) *throttledTCPProxy {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &throttledTCPProxy{
		lis:        lis,
		targetAddr: targetAddr,
		chunkBytes: chunkBytes,
		chunkDelay: chunkDelay,
		conns:      make(map[net.Conn]struct{}),
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			src, aErr := lis.Accept()
			if aErr != nil {
				return
			}
			p.wg.Add(1)
			go p.handleConn(src)
		}
	}()
	t.Cleanup(p.Close)
	return p
}

func (p *throttledTCPProxy) Addr() string { return p.lis.Addr().String() }

func closeQuietly(c io.Closer) {
	if c != nil {
		if err := c.Close(); err != nil {
			return
		}
	}
}

func (p *throttledTCPProxy) Close() {
	if p.closed.Swap(true) {
		return
	}
	closeQuietly(p.lis)
	p.mu.Lock()
	for c := range p.conns {
		closeQuietly(c)
	}
	p.mu.Unlock()
	p.wg.Wait()
}

func (p *throttledTCPProxy) trackConn(c net.Conn, add bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if add {
		if p.closed.Load() {
			closeQuietly(c)
			return
		}
		p.conns[c] = struct{}{}
	} else {
		delete(p.conns, c)
	}
}

func (p *throttledTCPProxy) handleConn(src net.Conn) {
	defer p.wg.Done()
	p.trackConn(src, true)
	defer func() {
		p.trackConn(src, false)
		closeQuietly(src)
	}()

	dst, err := net.Dial("tcp", p.targetAddr)
	if err != nil {
		return
	}
	p.trackConn(dst, true)
	defer func() {
		p.trackConn(dst, false)
		closeQuietly(dst)
	}()

	var copyWg sync.WaitGroup
	copyWg.Add(1)
	go func() {
		defer copyWg.Done()
		if _, copyErr := io.Copy(src, dst); copyErr != nil {
			closeQuietly(src)
			return
		}
		closeQuietly(src)
	}()

	buf := make([]byte, p.chunkBytes)
	for !p.closed.Load() {
		n, rErr := src.Read(buf)
		if n > 0 {
			if _, wErr := dst.Write(buf[:n]); wErr != nil {
				break
			}
			if p.chunkDelay > 0 {
				time.Sleep(p.chunkDelay)
			}
		}
		if rErr != nil {
			break
		}
	}
	closeQuietly(dst)
	copyWg.Wait()
}

// TestSlowSnapshotOver1SecCompletes reproduces the Phase 2 bug: a 4 MiB snapshot over real
// GRPCTransport throttled to >1.5s fails under the old 1s total timeout and retries forever.
func TestSlowSnapshotOver1SecCompletes(t *testing.T) {
	t.Parallel()

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", Role: snapshot.MemberVoter},
	}

	stores := make(map[string]*MemStorage, 3)
	fwds := make(map[string]*lateHandler, 3)
	trans := make(map[string]*transport.GRPCTransport, 3)
	for _, id := range ids {
		stores[id] = NewMemStorage()
		fwds[id] = &lateHandler{}
		g, err := transport.NewGRPC(transport.GRPCOptions{ListenAddr: "127.0.0.1:0", Handler: fwds[id]})
		require.NoError(t, err)
		require.NoError(t, g.Start())
		t.Cleanup(func() { require.NoError(t, g.Stop()) })
		trans[id] = g
	}

	// Register n1 <-> n2 immediately; attach n3 only after leader compaction so
	// pre-compaction AppendEntries cannot slip through the proxy and bypass InstallSnapshot.
	proxyToN3 := startThrottledTCPProxy(t, trans["n3"].Addr(), 256*1024, 110*time.Millisecond)
	for _, id := range []string{"n1", "n2"} {
		for _, peer := range []string{"n1", "n2"} {
			if peer != id {
				trans[id].AddPeer(peer, trans[peer].Addr())
			}
		}
	}
	for _, peer := range []string{"n1", "n2"} {
		trans["n3"].AddPeer(peer, trans[peer].Addr())
	}

	nodes := make(map[string]*Node, 3)
	for _, id := range ids {
		n, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  40 * time.Millisecond,
			ElectionTimeoutMin: 250 * time.Millisecond,
			ElectionTimeoutMax: 500 * time.Millisecond,
			RPCTimeout:         100 * time.Millisecond,
			Clock:              clock.NewReal(),
			Transport:          trans[id],
			Storage:            stores[id],
		})
		require.NoError(t, err)
		if id != "n3" {
			fwds[id].set(n)
		}
		nodes[id] = n
	}

	nodes["n1"].Start()
	defer nodes["n1"].Stop()
	nodes["n2"].Start()
	defer nodes["n2"].Stop()

	var leaderNode *Node
	require.Eventually(t, func() bool {
		for _, id := range []string{"n1", "n2"} {
			st, err := nodes[id].Status(context.Background())
			if err == nil && st.Role == RoleLeader {
				leaderNode = nodes[id]
				return true
			}
		}
		return false
	}, 4*time.Second, 20*time.Millisecond)

	var snapIdx uint64
	for i := range 6 {
		idx, _, err := leaderNode.Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("slow-snap-%d", i)))
		require.NoError(t, err)
		snapIdx = idx
	}
	// Ensure both live voters have committed/applied snapIdx, then compact BOTH so
	// whichever holds leadership must replicate to n3 via InstallSnapshot.
	snapBody := bytes.Repeat([]byte("S"), 4*1024*1024)
	for _, id := range []string{"n1", "n2"} {
		require.Eventually(t, func() bool {
			st, stErr := nodes[id].Status(context.Background())
			return stErr == nil && st.CommitIndex >= snapIdx
		}, 4*time.Second, 20*time.Millisecond)
		require.NoError(t, nodes[id].Snapshot(context.Background(), snapIdx, snapBody))
	}

	// Start n3 and wire peer addresses only after quorum compacted so transfer MUST use InstallSnapshot.
	fwds["n3"].set(nodes["n3"])
	nodes["n3"].Start()
	defer nodes["n3"].Stop()
	trans["n1"].AddPeer("n3", proxyToN3.Addr())
	trans["n2"].AddPeer("n3", proxyToN3.Addr())

	require.Eventually(t, func() bool {
		st3, sErr := nodes["n3"].Status(context.Background())
		return sErr == nil && st3.SnapshotIndex >= snapIdx
	}, 8*time.Second, 50*time.Millisecond, "slow progressing snapshot >1s never finished")
}

type slowInstallTransport struct {
	transport.Transport
	delay        time.Duration
	startedCh    chan struct{}
	startOnce    *sync.Once
	startedCount atomic.Int32
	mu           sync.Mutex
	releaseCh    chan struct{}
	hbReceived   atomic.Int64
}

func (s *slowInstallTransport) getReleaseCh() chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.releaseCh
}

func (s *slowInstallTransport) setReleaseCh(ch chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseCh = ch
}

func (s *slowInstallTransport) SendInstallSnapshot(ctx context.Context, peerID string, req *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error) {
	s.startedCount.Add(1)
	if s.startOnce != nil {
		s.startOnce.Do(func() {
			if s.startedCh != nil {
				close(s.startedCh)
			}
		})
	}
	if ch := s.getReleaseCh(); ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	} else if s.delay > 0 {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.Transport.SendInstallSnapshot(ctx, peerID, req)
}

func (s *slowInstallTransport) SendAppendEntries(ctx context.Context, peerID string, req *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error) {
	resp, err := s.Transport.SendAppendEntries(ctx, peerID, req)
	if err == nil && len(req.GetEntries()) == 0 {
		s.hbReceived.Add(1)
	}
	return resp, err
}

// TestLeaderStaysLeaderDuringSlowSnapshot reproduces the Phase 2 CheckQuorum / election bug:
// with n3 down, while n1 sends a slow snapshot to n2 (> ElectionTimeoutMax), replicateToPeer
// used to stop sending heartbeats to n2, causing n1 to lose quorum and step down.
func TestLeaderStaysLeaderDuringSlowSnapshot(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", RaftAddr: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", RaftAddr: "n3", Role: snapshot.MemberVoter},
	}
	net := transport.NewSimNet(seed, nil)
	defer net.Close()

	stores := map[string]*MemStorage{"n1": NewMemStorage(), "n2": NewMemStorage(), "n3": NewMemStorage()}
	fwds := map[string]*lateHandler{"n1": {}, "n2": {}, "n3": {}}
	baseN1 := net.Register("n1", fwds["n1"])
	baseN2 := net.Register("n2", fwds["n2"])
	baseN3 := net.Register("n3", fwds["n3"])
	for _, peer := range ids {
		if peer != "n1" {
			baseN1.AddPeer(peer, peer)
		}
		if peer != "n2" {
			baseN2.AddPeer(peer, peer)
		}
		if peer != "n3" {
			baseN3.AddPeer(peer, peer)
		}
	}

	startedCh := make(chan struct{})
	var startOnce sync.Once
	releaseCh := make(chan struct{})
	slowN1 := &slowInstallTransport{Transport: baseN1, startedCh: startedCh, startOnce: &startOnce, releaseCh: releaseCh}
	slowN2 := &slowInstallTransport{Transport: baseN2, startedCh: startedCh, startOnce: &startOnce, releaseCh: releaseCh}
	slowN1.AddPeer("n2", "n2")
	slowN1.AddPeer("n3", "n3")
	slowN2.AddPeer("n1", "n1")
	slowN2.AddPeer("n3", "n3")

	transMap := map[string]transport.Transport{"n1": slowN1, "n2": slowN2, "n3": baseN3}
	nodes := make(map[string]*Node, 3)
	for i, id := range ids {
		n, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  20 * time.Millisecond,
			ElectionTimeoutMin: 120 * time.Millisecond,
			ElectionTimeoutMax: 240 * time.Millisecond,
			RPCTimeout:         40 * time.Millisecond,
			AppendTimeout:      40 * time.Millisecond,
			Seed:               seed + int64(i+1)*17,
			Clock:              clock.NewReal(),
			Transport:          transMap[id],
			Storage:            stores[id],
		})
		require.NoError(t, err)
		fwds[id].set(n)
		nodes[id] = n
	}

	for _, id := range ids {
		nodes[id].Start()
	}
	defer func() {
		select {
		case <-releaseCh:
		default:
			close(releaseCh)
		}
		for _, id := range ids {
			nodes[id].Stop()
		}
	}()

	var leaderID string
	require.Eventually(t, func() bool {
		for _, id := range ids {
			st, err := nodes[id].Status(context.Background())
			if err == nil && st.Role == RoleLeader {
				leaderID = id
				return true
			}
		}
		return false
	}, 4*time.Second, 15*time.Millisecond)

	// Force n1 or n2 to be the active leader with the other active follower; stop n3 completely.
	victim := "n3"
	if leaderID == "n3" {
		_, err := nodes["n3"].TransferLeadership(context.Background(), "n1")
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			st, sErr := nodes["n1"].Status(context.Background())
			if sErr == nil && st.Role == RoleLeader {
				leaderID = "n1"
				return true
			}
			return false
		}, 3*time.Second, 15*time.Millisecond)
	}
	followerID := "n2"
	if leaderID == "n2" {
		followerID = "n1"
	}

	// Isolate followerID, commit entries on leaderID + n3, compact on leaderID, then bring n3 down.
	net.Isolate(followerID)
	var snapIdx uint64
	for i := range 6 {
		idx, _, err := nodes[leaderID].Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("e-%d", i)))
		require.NoError(t, err)
		snapIdx = idx
	}
	require.NoError(t, nodes[leaderID].Snapshot(context.Background(), snapIdx, []byte("state")))
	// Wait past AppendTimeout so any pre-snapshot AppendEntries to followerID fail/expire before healing.
	time.Sleep(45 * time.Millisecond)

	// Heal followerID so slow InstallSnapshot starts, then once snapshot-concurrent
	// heartbeats begin flowing to followerID, isolate n3 so ONLY followerID remains
	// across multiple election timeouts (> 450ms).
	hbBefore := slowN1.hbReceived.Load() + slowN2.hbReceived.Load()
	net.Heal()

	snapStarted := false
	select {
	case <-startedCh:
		snapStarted = true
	case <-time.After(3 * time.Second):
	}
	require.Eventually(t, func() bool {
		return slowN1.hbReceived.Load()+slowN2.hbReceived.Load() > hbBefore
	}, 2*time.Second, 5*time.Millisecond)
	net.Isolate(victim)
	time.Sleep(450 * time.Millisecond)

	// Leader must remain leader (heartbeats kept quorum active during slow snapshot transfer).
	stLeader, err := nodes[leaderID].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, RoleLeader, stLeader.Role, "leader stepped down during slow InstallSnapshot to sole surviving follower")

	// Also follower must NOT have inflated term or started elections due to heartbeat starvation.
	stFollower, err := nodes[followerID].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, stLeader.Term, stFollower.Term)

	close(releaseCh)
	doneSnap := false
	deadlineSnap := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadlineSnap) {
		st, sErr := nodes[followerID].Status(context.Background())
		if sErr == nil && st.SnapshotIndex >= snapIdx {
			doneSnap = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !doneSnap {
		stL, lErr := nodes[leaderID].Status(context.Background())
		stF, fErr := nodes[followerID].Status(context.Background())
		t.Fatalf("snapshot did not install: snapStarted=%v snapIdx=%d leader=(%v,%+v) follower=(%v,%+v)", snapStarted, snapIdx, lErr, stL, fErr, stF)
	}
}

type stallableTCPProxy struct {
	lis        net.Listener
	targetAddr string
	stalled    atomic.Bool
	unblockCh  chan struct{}
	mu         sync.Mutex
	conns      map[net.Conn]struct{}
	wg         sync.WaitGroup
	closed     atomic.Bool
	stallHits  atomic.Int32
}

func startStallableTCPProxy(t *testing.T, targetAddr string, initiallyStalled bool) *stallableTCPProxy {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &stallableTCPProxy{
		lis:        lis,
		targetAddr: targetAddr,
		unblockCh:  make(chan struct{}),
		conns:      make(map[net.Conn]struct{}),
	}
	p.stalled.Store(initiallyStalled)
	if !initiallyStalled {
		close(p.unblockCh)
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			src, aErr := lis.Accept()
			if aErr != nil {
				return
			}
			p.wg.Add(1)
			go p.serveConn(src)
		}
	}()
	t.Cleanup(p.Close)
	return p
}

func (p *stallableTCPProxy) Addr() string { return p.lis.Addr().String() }

func (p *stallableTCPProxy) Unstall() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stalled.Store(false)
	select {
	case <-p.unblockCh:
	default:
		close(p.unblockCh)
	}
}

func (p *stallableTCPProxy) Close() {
	if p.closed.Swap(true) {
		return
	}
	p.Unstall()
	closeQuietly(p.lis)
	p.mu.Lock()
	for c := range p.conns {
		closeQuietly(c)
	}
	p.mu.Unlock()
	p.wg.Wait()
}

func (p *stallableTCPProxy) trackConn(c net.Conn, add bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if add {
		if p.closed.Load() {
			closeQuietly(c)
			return
		}
		p.conns[c] = struct{}{}
	} else {
		delete(p.conns, c)
	}
}

func (p *stallableTCPProxy) serveConn(src net.Conn) {
	defer p.wg.Done()
	p.trackConn(src, true)
	defer func() {
		p.trackConn(src, false)
		closeQuietly(src)
	}()

	dst, err := net.Dial("tcp", p.targetAddr)
	if err != nil {
		return
	}
	p.trackConn(dst, true)
	defer func() {
		p.trackConn(dst, false)
		closeQuietly(dst)
	}()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if _, copyErr := io.Copy(src, dst); copyErr != nil {
			closeQuietly(src)
			return
		}
		closeQuietly(src)
	}()

	buf := make([]byte, 32*1024)
	forwarded := 0
	for !p.closed.Load() {
		n, rErr := src.Read(buf)
		if n > 0 {
			// Let initial HTTP/2 handshake/headers + a few KB through, then stall forwarding
			// until Unstall() so stream.Send blocks on HTTP/2 flow control.
			if p.stalled.Load() && forwarded > 16*1024 {
				p.stallHits.Add(1)
				p.mu.Lock()
				ch := p.unblockCh
				p.mu.Unlock()
				<-ch
				if p.closed.Load() {
					break
				}
			}
			if _, wErr := dst.Write(buf[:n]); wErr != nil {
				break
			}
			forwarded += n
		}
		if rErr != nil {
			break
		}
	}
	closeQuietly(dst)
	wg.Wait()
}

func TestStalledInstallSnapshotCancelledAndRetried(t *testing.T) {
	t.Parallel()

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", Role: snapshot.MemberVoter},
	}

	stores := make(map[string]*MemStorage, 3)
	fwds := make(map[string]*lateHandler, 3)
	trans := make(map[string]*transport.GRPCTransport, 3)
	for _, id := range ids {
		stores[id] = NewMemStorage()
		fwds[id] = &lateHandler{}
		g, err := transport.NewGRPC(transport.GRPCOptions{
			ListenAddr:              "127.0.0.1:0",
			Handler:                 fwds[id],
			SnapshotProgressTimeout: 200 * time.Millisecond,
			SnapshotInstallTimeout:  2 * time.Second,
		})
		require.NoError(t, err)
		require.NoError(t, g.Start())
		t.Cleanup(func() { require.NoError(t, g.Stop()) })
		trans[id] = g
	}

	proxy := startStallableTCPProxy(t, trans["n3"].Addr(), true)
	trans["n1"].AddPeer("n2", trans["n2"].Addr())
	trans["n2"].AddPeer("n1", trans["n1"].Addr())
	trans["n3"].AddPeer("n1", trans["n1"].Addr())
	trans["n3"].AddPeer("n2", trans["n2"].Addr())

	nodes := make(map[string]*Node, 3)
	for _, id := range ids {
		n, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  40 * time.Millisecond,
			ElectionTimeoutMin: 250 * time.Millisecond,
			ElectionTimeoutMax: 500 * time.Millisecond,
			RPCTimeout:         100 * time.Millisecond,
			Clock:              clock.NewReal(),
			Transport:          trans[id],
			Storage:            stores[id],
		})
		require.NoError(t, err)
		if id != "n3" {
			fwds[id].set(n)
		}
		nodes[id] = n
	}

	nodes["n1"].Start()
	defer nodes["n1"].Stop()
	nodes["n2"].Start()
	defer nodes["n2"].Stop()

	var leaderNode *Node
	require.Eventually(t, func() bool {
		for _, id := range []string{"n1", "n2"} {
			st, err := nodes[id].Status(context.Background())
			if err == nil && st.Role == RoleLeader {
				leaderNode = nodes[id]
				return true
			}
		}
		return false
	}, 4*time.Second, 20*time.Millisecond)

	var snapIdx uint64
	for i := range 5 {
		idx, _, err := leaderNode.Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("stall-%d", i)))
		require.NoError(t, err)
		snapIdx = idx
	}
	// 3 MiB forces HTTP/2 flow control blocking when proxy stalls. Compact both
	// live voters so n3 always needs InstallSnapshot even if leadership moves.
	stallBody := bytes.Repeat([]byte("P"), 3*1024*1024)
	for _, id := range []string{"n1", "n2"} {
		require.Eventually(t, func() bool {
			st, stErr := nodes[id].Status(context.Background())
			return stErr == nil && st.CommitIndex >= snapIdx
		}, 4*time.Second, 20*time.Millisecond)
		require.NoError(t, nodes[id].Snapshot(context.Background(), snapIdx, stallBody))
	}

	fwds["n3"].set(nodes["n3"])
	nodes["n3"].Start()
	defer nodes["n3"].Stop()
	trans["n1"].AddPeer("n3", proxy.Addr())
	trans["n2"].AddPeer("n3", proxy.Addr())

	// Wait until the stalled stream triggers at least one timeout cancellation.
	require.Eventually(t, func() bool {
		return proxy.stallHits.Load() > 0
	}, 4*time.Second, 20*time.Millisecond)
	time.Sleep(350 * time.Millisecond)

	stMid, err := nodes["n3"].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(0), stMid.SnapshotIndex)

	// Unstall proxy: next retry must succeed and install the snapshot.
	proxy.Unstall()
	require.Eventually(t, func() bool {
		st, sErr := nodes["n3"].Status(context.Background())
		return sErr == nil && st.SnapshotIndex >= snapIdx
	}, 6*time.Second, 30*time.Millisecond)
}

type slowSaveHandler struct {
	transport.Handler
	saveDelay time.Duration
}

func (s *slowSaveHandler) HandleInstallSnapshot(ctx context.Context, req *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error) {
	tm := time.NewTimer(s.saveDelay)
	defer tm.Stop()
	select {
	case <-tm.C:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return s.Handler.HandleInstallSnapshot(ctx, req)
}

func TestInstallSnapshotInstallTimeoutPhase(t *testing.T) {
	t.Parallel()

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", Role: snapshot.MemberVoter},
	}

	stores := make(map[string]*MemStorage, 3)
	fwds := make(map[string]*lateHandler, 3)
	trans := make(map[string]*transport.GRPCTransport, 3)
	for _, id := range ids {
		stores[id] = NewMemStorage()
		fwds[id] = &lateHandler{}
		var h transport.Handler = fwds[id]
		if id == "n3" {
			// Save delay 250ms > SnapshotProgressTimeout (80ms) but < SnapshotInstallTimeout (600ms).
			h = &slowSaveHandler{Handler: fwds[id], saveDelay: 250 * time.Millisecond}
		}
		g, err := transport.NewGRPC(transport.GRPCOptions{
			ListenAddr:              "127.0.0.1:0",
			Handler:                 h,
			SnapshotProgressTimeout: 80 * time.Millisecond,
			SnapshotInstallTimeout:  600 * time.Millisecond,
		})
		require.NoError(t, err)
		require.NoError(t, g.Start())
		t.Cleanup(func() { require.NoError(t, g.Stop()) })
		trans[id] = g
	}
	trans["n1"].AddPeer("n2", trans["n2"].Addr())
	trans["n2"].AddPeer("n1", trans["n1"].Addr())
	trans["n3"].AddPeer("n1", trans["n1"].Addr())
	trans["n3"].AddPeer("n2", trans["n2"].Addr())

	nodes := make(map[string]*Node, 3)
	for _, id := range ids {
		n, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  40 * time.Millisecond,
			ElectionTimeoutMin: 250 * time.Millisecond,
			ElectionTimeoutMax: 500 * time.Millisecond,
			RPCTimeout:         100 * time.Millisecond,
			Clock:              clock.NewReal(),
			Transport:          trans[id],
			Storage:            stores[id],
		})
		require.NoError(t, err)
		if id != "n3" {
			fwds[id].set(n)
		}
		nodes[id] = n
	}

	nodes["n1"].Start()
	defer nodes["n1"].Stop()
	nodes["n2"].Start()
	defer nodes["n2"].Stop()

	var leaderNode *Node
	require.Eventually(t, func() bool {
		for _, id := range []string{"n1", "n2"} {
			st, err := nodes[id].Status(context.Background())
			if err == nil && st.Role == RoleLeader {
				leaderNode = nodes[id]
				return true
			}
		}
		return false
	}, 4*time.Second, 20*time.Millisecond)

	var snapIdx uint64
	for i := range 4 {
		idx, _, err := leaderNode.Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("inst-%d", i)))
		require.NoError(t, err)
		snapIdx = idx
	}
	require.NoError(t, leaderNode.Snapshot(context.Background(), snapIdx, []byte("small-state-slow-save")))

	fwds["n3"].set(nodes["n3"])
	nodes["n3"].Start()
	defer nodes["n3"].Stop()
	trans["n1"].AddPeer("n3", trans["n3"].Addr())
	trans["n2"].AddPeer("n3", trans["n3"].Addr())

	require.Eventually(t, func() bool {
		st, err := nodes["n3"].Status(context.Background())
		return err == nil && st.SnapshotIndex >= snapIdx
	}, 4*time.Second, 25*time.Millisecond)
}

type cancelWatchTransport struct {
	transport.Transport
	mu         sync.Mutex
	targets    map[string]bool
	startedCh  chan struct{}
	canceledCh chan struct{}
}

func newCancelWatchTransport(base transport.Transport, targets ...string) *cancelWatchTransport {
	tm := make(map[string]bool, len(targets))
	for _, id := range targets {
		tm[id] = true
	}
	return &cancelWatchTransport{
		Transport:  base,
		targets:    tm,
		startedCh:  make(chan struct{}),
		canceledCh: make(chan struct{}),
	}
}

func (c *cancelWatchTransport) resetWatch(peerID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.targets[peerID] = true
	c.startedCh = make(chan struct{})
	c.canceledCh = make(chan struct{})
}

func (c *cancelWatchTransport) SendInstallSnapshot(ctx context.Context, peerID string, req *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error) {
	c.mu.Lock()
	watched := c.targets[peerID]
	started := c.startedCh
	canceled := c.canceledCh
	c.mu.Unlock()
	if watched {
		c.mu.Lock()
		select {
		case <-started:
		default:
			close(started)
		}
		c.mu.Unlock()
		<-ctx.Done()
		c.mu.Lock()
		select {
		case <-canceled:
		default:
			close(canceled)
		}
		c.mu.Unlock()
		return nil, ctx.Err()
	}
	return c.Transport.SendInstallSnapshot(ctx, peerID, req)
}

func TestInstallSnapshotCancelledOnStepDownRemoveAndStop(t *testing.T) {
	t.Parallel()

	t.Run("StepDown", func(t *testing.T) {
		t.Parallel()
		net := transport.NewSimNet(testSeed(t), clock.NewReal())
		defer net.Close()
		fwd := &lateHandler{}
		baseTr := net.Register("n1", fwd)
		baseTr.AddPeer("n2", "n2")
		watchTr := newCancelWatchTransport(baseTr, "n2")

		n, err := NewNode(Config{
			ID:                 "n1",
			Peers:              []snapshot.Member{{ID: "n1", Role: snapshot.MemberVoter}},
			HeartbeatInterval:  20 * time.Millisecond,
			ElectionTimeoutMin: 120 * time.Millisecond,
			ElectionTimeoutMax: 240 * time.Millisecond,
			RPCTimeout:         40 * time.Millisecond,
			Clock:              clock.NewReal(),
			Transport:          watchTr,
			Storage:            NewMemStorage(),
		})
		require.NoError(t, err)
		fwd.set(n)
		n.Start()
		defer n.Stop()

		require.Eventually(t, func() bool {
			st, stErr := n.Status(context.Background())
			return stErr == nil && st.Role == RoleLeader
		}, 2*time.Second, 10*time.Millisecond)

		idx1, _, err := n.Propose(context.Background(), wal.EntryNormal, []byte("seed-1"))
		require.NoError(t, err)
		// Add learner n2 while n2 is unreachable so n2.nextIndex stays at idx1+1.
		require.NoError(t, n.ProposeConfigChange(context.Background(), ConfigChange{Op: ConfigAddLearner, NodeID: "n2", RaftAddr: "n2"}))
		// Propose more entries and compact past n2.nextIndex so InstallSnapshot triggers for n2.
		idx2, _, err := n.Propose(context.Background(), wal.EntryNormal, []byte("seed-2"))
		require.NoError(t, err)
		require.Greater(t, idx2, idx1)
		require.NoError(t, n.Snapshot(context.Background(), idx2, []byte("snap")))

		select {
		case <-watchTr.startedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("snapshot transfer to n2 did not start")
		}

		// Force stepDown via higher-term RequestVote -> must cancel transfer immediately.
		rvResp, rvErr := n.HandleRequestVote(context.Background(), &raftkvv1.RequestVoteRequest{Term: 99, CandidateId: "n9", LastLogIndex: 99, LastLogTerm: 99})
		require.NoError(t, rvErr)
		require.Equal(t, uint64(99), rvResp.GetTerm())
		select {
		case <-watchTr.canceledCh:
		case <-time.After(2 * time.Second):
			t.Fatal("snapshot transfer was not cancelled on leader stepDown")
		}
	})

	t.Run("RemovePeerAndStop", func(t *testing.T) {
		t.Parallel()
		net := transport.NewSimNet(testSeed(t), clock.NewReal())
		defer net.Close()
		fwd := &lateHandler{}
		baseTr := net.Register("n1", fwd)
		baseTr.AddPeer("n2", "n2")
		baseTr.AddPeer("n3", "n3")
		watchTr := newCancelWatchTransport(baseTr, "n2")

		n, err := NewNode(Config{
			ID:                 "n1",
			Peers:              []snapshot.Member{{ID: "n1", Role: snapshot.MemberVoter}},
			HeartbeatInterval:  20 * time.Millisecond,
			ElectionTimeoutMin: 120 * time.Millisecond,
			ElectionTimeoutMax: 240 * time.Millisecond,
			RPCTimeout:         40 * time.Millisecond,
			Clock:              clock.NewReal(),
			Transport:          watchTr,
			Storage:            NewMemStorage(),
		})
		require.NoError(t, err)
		fwd.set(n)
		n.Start()
		defer n.Stop()

		require.Eventually(t, func() bool {
			st, stErr := n.Status(context.Background())
			return stErr == nil && st.Role == RoleLeader
		}, 2*time.Second, 10*time.Millisecond)

		_, _, err = n.Propose(context.Background(), wal.EntryNormal, []byte("seed-1"))
		require.NoError(t, err)
		require.NoError(t, n.ProposeConfigChange(context.Background(), ConfigChange{Op: ConfigAddLearner, NodeID: "n2", RaftAddr: "n2"}))
		idx2, _, err := n.Propose(context.Background(), wal.EntryNormal, []byte("seed-2"))
		require.NoError(t, err)
		require.NoError(t, n.Snapshot(context.Background(), idx2, []byte("snap-1")))

		select {
		case <-watchTr.startedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("snapshot transfer to n2 did not start")
		}

		require.NoError(t, n.ProposeConfigChange(context.Background(), ConfigChange{Op: ConfigRemoveNode, NodeID: "n2"}))
		select {
		case <-watchTr.canceledCh:
		case <-time.After(2 * time.Second):
			t.Fatal("snapshot transfer was not cancelled on RemoveNode")
		}

		// Also verify Stop cancels an active transfer without hanging.
		watchTr.resetWatch("n3")
		started3 := watchTr.startedCh
		canceled3 := watchTr.canceledCh
		require.NoError(t, n.ProposeConfigChange(context.Background(), ConfigChange{Op: ConfigAddLearner, NodeID: "n3", RaftAddr: "n3"}))
		idx3, _, err := n.Propose(context.Background(), wal.EntryNormal, []byte("seed-3"))
		require.NoError(t, err)
		require.NoError(t, n.Snapshot(context.Background(), idx3, []byte("snap-2")))

		select {
		case <-started3:
		case <-time.After(2 * time.Second):
			t.Fatal("snapshot transfer to n3 did not start")
		}

		stopDone := make(chan struct{})
		go func() {
			n.Stop()
			close(stopDone)
		}()
		select {
		case <-canceled3:
		case <-time.After(2 * time.Second):
			t.Fatal("snapshot transfer was not cancelled on Stop")
		}
		select {
		case <-stopDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Node.Stop hung waiting for snapshot transfer")
		}
	})
}

func TestFollowerCatchesUpWhileWritesContinue(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", RaftAddr: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", RaftAddr: "n3", Role: snapshot.MemberVoter},
	}
	net := transport.NewSimNet(seed, nil)
	defer net.Close()

	stores := map[string]*MemStorage{"n1": NewMemStorage(), "n2": NewMemStorage(), "n3": NewMemStorage()}
	fwds := map[string]*lateHandler{"n1": {}, "n2": {}, "n3": {}}
	baseN1 := net.Register("n1", fwds["n1"])
	baseN2 := net.Register("n2", fwds["n2"])
	baseN3 := net.Register("n3", fwds["n3"])
	for _, peer := range ids {
		if peer != "n1" {
			baseN1.AddPeer(peer, peer)
		}
		if peer != "n2" {
			baseN2.AddPeer(peer, peer)
		}
		if peer != "n3" {
			baseN3.AddPeer(peer, peer)
		}
	}

	startedCh := make(chan struct{})
	var startOnce sync.Once
	releaseCh := make(chan struct{})
	slowN1 := &slowInstallTransport{Transport: baseN1, startedCh: startedCh, startOnce: &startOnce, releaseCh: releaseCh}
	slowN2 := &slowInstallTransport{Transport: baseN2, startedCh: startedCh, startOnce: &startOnce, releaseCh: releaseCh}
	slowN3 := &slowInstallTransport{Transport: baseN3, startedCh: startedCh, startOnce: &startOnce, releaseCh: releaseCh}

	transMap := map[string]transport.Transport{"n1": slowN1, "n2": slowN2, "n3": slowN3}
	nodes := make(map[string]*Node, 3)
	for i, id := range ids {
		n, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  30 * time.Millisecond,
			ElectionTimeoutMin: 300 * time.Millisecond,
			ElectionTimeoutMax: 600 * time.Millisecond,
			RPCTimeout:         50 * time.Millisecond,
			AppendTimeout:      50 * time.Millisecond,
			MaxAppendEntries:   4,
			SnapshotThreshold:  10, // hard deferral limit = max(20, 16) = 20 entries
			Seed:               seed + int64(i+1)*23,
			Clock:              clock.NewReal(),
			Transport:          transMap[id],
			Storage:            stores[id],
		})
		require.NoError(t, err)
		fwds[id].set(n)
		nodes[id] = n
	}

	for _, id := range ids {
		nodes[id].Start()
	}
	defer func() {
		for _, s := range []*slowInstallTransport{slowN1, slowN2, slowN3} {
			if ch := s.getReleaseCh(); ch != nil {
				select {
				case <-ch:
				default:
					close(ch)
				}
			}
		}
		for _, id := range ids {
			nodes[id].Stop()
		}
	}()

	var leaderID string
	require.Eventually(t, func() bool {
		for _, id := range ids {
			st, err := nodes[id].Status(context.Background())
			if err == nil && st.Role == RoleLeader {
				leaderID = id
				return true
			}
		}
		return false
	}, 4*time.Second, 15*time.Millisecond)

	var lagging string
	for _, id := range ids {
		if id != leaderID {
			lagging = id
			break
		}
	}

	// Isolate lagging follower, propose 6 entries, and compact at snap1 so it needs InstallSnapshot.
	net.Isolate(lagging)
	var snap1 uint64
	for i := range 6 {
		idx, _, err := nodes[leaderID].Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("pre-%d", i)))
		require.NoError(t, err)
		snap1 = idx
	}
	require.NoError(t, nodes[leaderID].Snapshot(context.Background(), snap1, []byte("snap-1")))
	// Let pre-snapshot AppendEntries to lagging expire/drop before healing.
	time.Sleep(70 * time.Millisecond)

	// Heal lagging follower so slow InstallSnapshot starts and blocks on releaseCh.
	net.Heal()
	select {
	case <-startedCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("InstallSnapshot to %s did not start", lagging)
	}

	// Continue writing entries while transfer is active (< hard deferral limit 20).
	var midIdx uint64
	for i := range 10 {
		idx, _, err := nodes[leaderID].Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("during-%d", i)))
		require.NoError(t, err)
		midIdx = idx
	}

	// Compaction is deferred while InstallSnapshot is inflight (< hard limit).
	deferErr := nodes[leaderID].Snapshot(context.Background(), midIdx, []byte("snap-mid"))
	require.ErrorIs(t, deferErr, ErrSnapshotDeferred)

	// Release transfer: follower must catch all the way up to midIdx via AppendEntries without a 2nd snapshot.
	close(releaseCh)
	require.Eventually(t, func() bool {
		st, err := nodes[lagging].Status(context.Background())
		return err == nil && st.SnapshotIndex == snap1 && st.LastApplied >= midIdx
	}, 4*time.Second, 20*time.Millisecond)

	// Also verify hard limit: exceed 2*SnapshotThreshold entries while a transfer is inflight -> compaction proceeds.
	releaseCh2 := make(chan struct{})
	slowN1.setReleaseCh(releaseCh2)
	slowN2.setReleaseCh(releaseCh2)
	slowN3.setReleaseCh(releaseCh2)
	net.Isolate(lagging)
	var snap2 uint64
	for i := range 4 {
		idx, _, err := nodes[leaderID].Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("s2-%d", i)))
		require.NoError(t, err)
		snap2 = idx
	}
	baseCount := slowN1.startedCount.Load() + slowN2.startedCount.Load() + slowN3.startedCount.Load()
	require.NoError(t, nodes[leaderID].Snapshot(context.Background(), snap2, []byte("snap-2")))
	// Wait past AppendTimeout so pre-snapshot AppendEntries to lagging expire/drop before healing.
	time.Sleep(70 * time.Millisecond)
	net.Heal()
	require.Eventually(t, func() bool {
		return slowN1.startedCount.Load()+slowN2.startedCount.Load()+slowN3.startedCount.Load() > baseCount
	}, 3*time.Second, 10*time.Millisecond)

	// Push 25 entries (> hard cap 20) while InstallSnapshot is inflight.
	var tailIdx uint64
	for i := range 25 {
		idx, _, err := nodes[leaderID].Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("cap-%d", i)))
		require.NoError(t, err)
		tailIdx = idx
	}
	require.NoError(t, nodes[leaderID].Snapshot(context.Background(), tailIdx-2, []byte("snap-forced")))
	stAfterCap, err := nodes[leaderID].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, tailIdx-2, stAfterCap.SnapshotIndex)
}

func TestOversizedSnapshotLogsClearError(t *testing.T) {
	t.Parallel()

	net := transport.NewSimNet(testSeed(t), clock.NewFake(time.Unix(1, 0)))
	defer net.Close()
	fwd := &lateHandler{}
	tr := net.Register("n1", fwd)

	var logBuf bytes.Buffer
	var logMu sync.Mutex
	logger := slog.New(slog.NewJSONHandler(&syncWriter{mu: &logMu, buf: &logBuf}, nil))

	n, err := NewNode(Config{
		ID:        "n1",
		Peers:     []snapshot.Member{{ID: "n1", Role: snapshot.MemberVoter}},
		Clock:     clock.NewFake(time.Unix(1, 0)),
		Transport: tr,
		Storage:   NewMemStorage(),
		Logger:    logger,
	})
	require.NoError(t, err)
	n.maxSnapBytes = 1024
	fwd.set(n)
	n.Start()
	defer n.Stop()

	err = n.Snapshot(context.Background(), 1, bytes.Repeat([]byte("X"), 2048))
	require.Error(t, err)
	require.Contains(t, err.Error(), "exceeds max")
	logMu.Lock()
	require.True(t, strings.Contains(logBuf.String(), "512 MiB limit"))
	logMu.Unlock()
}

type blockingSnapshotStorage struct {
	Storage
	delay        time.Duration
	saveCalls    atomic.Int32
	compactCalls atomic.Int32
	startedCh    chan struct{}
	startOnce    *sync.Once
	failErr      error
}

func (b *blockingSnapshotStorage) SaveSnapshot(snap snapshot.Snapshot) error {
	b.saveCalls.Add(1)
	if b.startOnce != nil {
		b.startOnce.Do(func() {
			if b.startedCh != nil {
				close(b.startedCh)
			}
		})
	}
	if b.delay > 0 {
		time.Sleep(b.delay)
	}
	if b.failErr != nil {
		return b.failErr
	}
	return b.Storage.SaveSnapshot(snap)
}

func (b *blockingSnapshotStorage) CompactWAL(upToIndex uint64) error {
	b.compactCalls.Add(1)
	return b.Storage.CompactWAL(upToIndex)
}

func TestLocalSnapshotDoesNotBlockLeaderLoop(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", RaftAddr: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", RaftAddr: "n3", Role: snapshot.MemberVoter},
	}
	net := transport.NewSimNet(seed, nil)
	defer net.Close()

	stores := make(map[string]*blockingSnapshotStorage, 3)
	fwds := make(map[string]*lateHandler, 3)
	nodes := make(map[string]*Node, 3)
	startedCh := make(chan struct{})
	var startOnce sync.Once
	for i, id := range ids {
		stores[id] = &blockingSnapshotStorage{
			Storage:   NewMemStorage(),
			delay:     2 * time.Second,
			startedCh: startedCh,
			startOnce: &startOnce,
		}
		fwds[id] = &lateHandler{}
		tr := net.Register(id, fwds[id])
		for _, p := range ids {
			if p != id {
				tr.AddPeer(p, p)
			}
		}
		n, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  50 * time.Millisecond,
			ElectionTimeoutMin: 300 * time.Millisecond,
			ElectionTimeoutMax: 600 * time.Millisecond,
			RPCTimeout:         120 * time.Millisecond,
			Seed:               seed + int64(i+1)*31,
			Clock:              clock.NewReal(),
			Transport:          tr,
			Storage:            stores[id],
		})
		require.NoError(t, err)
		fwds[id].set(n)
		nodes[id] = n
	}
	for _, id := range ids {
		nodes[id].Start()
	}
	defer func() {
		for _, id := range ids {
			nodes[id].Stop()
		}
	}()

	var leaderID string
	var initialTerm uint64
	require.Eventually(t, func() bool {
		for _, id := range ids {
			st, err := nodes[id].Status(context.Background())
			if err == nil && st.Role == RoleLeader {
				leaderID = id
				initialTerm = st.Term
				return true
			}
		}
		return false
	}, 4*time.Second, 15*time.Millisecond)

	var snapIdx uint64
	for i := range 5 {
		idx, _, err := nodes[leaderID].Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("pre-%d", i)))
		require.NoError(t, err)
		snapIdx = idx
	}

	snapErrCh := make(chan error, 1)
	go func() {
		snapErrCh <- nodes[leaderID].Snapshot(context.Background(), snapIdx, []byte("big-snap"))
	}()

	select {
	case <-startedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("leader SaveSnapshot did not start")
	}

	// While SaveSnapshot blocks for 2s, event loop must stay responsive and keep committing writes
	// in the same term without stepping down.
	statusCtx, cancelStatus := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelStatus()
	stMid, err := nodes[leaderID].Status(statusCtx)
	require.NoError(t, err, "leader event loop blocked during SaveSnapshot")
	require.Equal(t, RoleLeader, stMid.Role)
	require.Equal(t, initialTerm, stMid.Term)

	for i := range 4 {
		pCtx, pCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		_, pTerm, pErr := nodes[leaderID].Propose(pCtx, wal.EntryNormal, []byte(fmt.Sprintf("during-%d", i)))
		pCancel()
		require.NoError(t, pErr, "leader could not commit writes while snapshot saved in background")
		require.Equal(t, initialTerm, pTerm)
		time.Sleep(150 * time.Millisecond)
	}

	require.NoError(t, <-snapErrCh)
	stEnd, err := nodes[leaderID].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, RoleLeader, stEnd.Role)
	require.Equal(t, initialTerm, stEnd.Term)
	require.GreaterOrEqual(t, stEnd.SnapshotIndex, snapIdx)
}

func TestInstallSnapshotDoesNotBlockFollowerLoop(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", RaftAddr: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", RaftAddr: "n3", Role: snapshot.MemberVoter},
	}
	net := transport.NewSimNet(seed, nil)
	defer net.Close()

	memStores := map[string]*MemStorage{"n1": NewMemStorage(), "n2": NewMemStorage(), "n3": NewMemStorage()}
	startedCh := make(chan struct{})
	var startOnce sync.Once
	slowN3 := &blockingSnapshotStorage{
		Storage:   memStores["n3"],
		delay:     2 * time.Second,
		startedCh: startedCh,
		startOnce: &startOnce,
	}
	storages := map[string]Storage{"n1": memStores["n1"], "n2": memStores["n2"], "n3": slowN3}
	fwds := map[string]*lateHandler{"n1": {}, "n2": {}, "n3": {}}
	nodes := make(map[string]*Node, 3)

	for i, id := range ids {
		tr := net.Register(id, fwds[id])
		for _, p := range ids {
			if p != id {
				tr.AddPeer(p, p)
			}
		}
		n, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  50 * time.Millisecond,
			ElectionTimeoutMin: 300 * time.Millisecond,
			ElectionTimeoutMax: 600 * time.Millisecond,
			RPCTimeout:         120 * time.Millisecond,
			AppendTimeout:      120 * time.Millisecond,
			Seed:               seed + int64(i+1)*37,
			Clock:              clock.NewReal(),
			Transport:          tr,
			Storage:            storages[id],
		})
		require.NoError(t, err)
		fwds[id].set(n)
		nodes[id] = n
	}
	for _, id := range ids {
		nodes[id].Start()
	}
	defer func() {
		for _, id := range ids {
			nodes[id].Stop()
		}
	}()

	var leaderID string
	var initialTerm uint64
	require.Eventually(t, func() bool {
		for _, id := range ids {
			st, err := nodes[id].Status(context.Background())
			if err == nil && st.Role == RoleLeader {
				leaderID = id
				initialTerm = st.Term
				return true
			}
		}
		return false
	}, 4*time.Second, 15*time.Millisecond)

	lagging := "n3"
	if leaderID == "n3" {
		_, err := nodes["n3"].TransferLeadership(context.Background(), "n1")
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			st, sErr := nodes["n1"].Status(context.Background())
			if sErr == nil && st.Role == RoleLeader {
				leaderID = "n1"
				initialTerm = st.Term
				return true
			}
			return false
		}, 3*time.Second, 15*time.Millisecond)
	}

	net.Isolate(lagging)
	var snapIdx uint64
	for i := range 5 {
		idx, _, err := nodes[leaderID].Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("lag-%d", i)))
		require.NoError(t, err)
		snapIdx = idx
	}
	require.NoError(t, nodes[leaderID].Snapshot(context.Background(), snapIdx, []byte("snap-payload")))
	time.Sleep(80 * time.Millisecond)
	net.Heal()

	select {
	case <-startedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("follower SaveSnapshot did not start")
	}

	// While follower SaveSnapshot blocks for 2s:
	// 1) Follower event loop stays responsive to Status() and heartbeats (no term inflation).
	// 2) Leader keeps its term and commits writes.
	// 3) Follower does NOT report SnapshotIndex >= snapIdx before SaveSnapshot finishes.
	stCtx, cancelSt := context.WithTimeout(context.Background(), 200*time.Millisecond)
	stLagMid, err := nodes[lagging].Status(stCtx)
	cancelSt()
	require.NoError(t, err, "follower event loop blocked during InstallSnapshot SaveSnapshot")
	require.Equal(t, initialTerm, stLagMid.Term)
	require.Equal(t, uint64(0), stLagMid.SnapshotIndex)

	for i := range 3 {
		pCtx, pCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		_, pTerm, pErr := nodes[leaderID].Propose(pCtx, wal.EntryNormal, []byte(fmt.Sprintf("follow-up-%d", i)))
		pCancel()
		require.NoError(t, pErr)
		require.Equal(t, initialTerm, pTerm)
		time.Sleep(200 * time.Millisecond)
	}

	require.Eventually(t, func() bool {
		st, sErr := nodes[lagging].Status(context.Background())
		return sErr == nil && st.SnapshotIndex >= snapIdx
	}, 4*time.Second, 30*time.Millisecond)

	stLeaderEnd, err := nodes[leaderID].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, RoleLeader, stLeaderEnd.Role)
	require.Equal(t, initialTerm, stLeaderEnd.Term)
	_, _, hasSnap, loadErr := memStores[lagging].Load()
	require.NoError(t, loadErr)
	require.True(t, hasSnap)
}

func TestLocalSnapshotSaveErrorKeepsLog(t *testing.T) {
	t.Parallel()

	net := transport.NewSimNet(testSeed(t), clock.NewReal())
	defer net.Close()
	fwd := &lateHandler{}
	tr := net.Register("n1", fwd)

	mem := NewMemStorage()
	store := &blockingSnapshotStorage{
		Storage: mem,
		failErr: errors.New("disk full"),
	}
	n, err := NewNode(Config{
		ID:        "n1",
		Peers:     []snapshot.Member{{ID: "n1", Role: snapshot.MemberVoter}},
		Clock:     clock.NewReal(),
		Transport: tr,
		Storage:   store,
	})
	require.NoError(t, err)
	fwd.set(n)
	n.Start()
	defer n.Stop()

	require.Eventually(t, func() bool {
		st, sErr := n.Status(context.Background())
		return sErr == nil && st.Role == RoleLeader
	}, 2*time.Second, 10*time.Millisecond)

	var snapIdx uint64
	for i := range 3 {
		idx, _, pErr := n.Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("k-%d", i)))
		require.NoError(t, pErr)
		snapIdx = idx
	}

	err = n.Snapshot(context.Background(), snapIdx, []byte("snap-fail"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "disk full")
	require.Equal(t, int32(0), store.compactCalls.Load(), "failed SaveSnapshot must not compact WAL")

	st, err := n.Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(0), st.SnapshotIndex)
	require.Equal(t, snapIdx, st.LastLogIndex)

	rec, _, hasSnap, loadErr := mem.Load()
	require.NoError(t, loadErr)
	require.False(t, hasSnap)
	require.GreaterOrEqual(t, len(rec.Entries), 4)
}

func TestLocalSnapshotSingleConcurrentSaveAndNewerInstall(t *testing.T) {
	t.Parallel()

	net := transport.NewSimNet(testSeed(t), clock.NewReal())
	defer net.Close()
	fwd := &lateHandler{}
	tr := net.Register("n1", fwd)

	mem := NewMemStorage()
	localStarted := make(chan struct{})
	var localOnce sync.Once
	releaseLocal := make(chan struct{})
	store := &gatedLocalAndInstantInstallStorage{
		Storage:      mem,
		localIndex:   4,
		localStarted: localStarted,
		localOnce:    &localOnce,
		releaseLocal: releaseLocal,
	}

	n, err := NewNode(Config{
		ID:        "n1",
		Peers:     []snapshot.Member{{ID: "n1", Role: snapshot.MemberVoter}, {ID: "n2", Role: snapshot.MemberVoter}},
		Clock:     clock.NewReal(),
		Transport: tr,
		Storage:   store,
	})
	require.NoError(t, err)
	fwd.set(n)
	n.Start()
	defer func() {
		select {
		case <-releaseLocal:
		default:
			close(releaseLocal)
		}
		n.Stop()
	}()

	// Seed committed entries 1..4 on n1 as follower via AppendEntries from n2.
	var entries []*raftkvv1.LogEntry
	for i := uint64(1); i <= 4; i++ {
		entries = append(entries, &raftkvv1.LogEntry{Index: i, Term: 1, Kind: raftkvv1.EntryKind_ENTRY_KIND_NORMAL, Data: []byte("v")})
	}
	aeResp, err := n.HandleAppendEntries(context.Background(), &raftkvv1.AppendEntriesRequest{
		Term:         1,
		LeaderId:     "n2",
		Entries:      entries,
		LeaderCommit: 4,
	})
	require.NoError(t, err)
	require.True(t, aeResp.GetSuccess())

	// Start local Snapshot(4) which blocks inside SaveSnapshot on releaseLocal.
	errCh := make(chan error, 1)
	go func() {
		errCh <- n.Snapshot(context.Background(), 4, []byte("local-4"))
	}()

	select {
	case <-localStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("local SaveSnapshot did not start")
	}

	// Second concurrent local Snapshot must fail fast with ErrSnapshotInProgress.
	err2 := n.Snapshot(context.Background(), 4, []byte("local-dup"))
	require.ErrorIs(t, err2, ErrSnapshotInProgress)

	// Meanwhile, leader installs a newer snapshot at index 8.
	isResp, err := n.HandleInstallSnapshot(context.Background(), &raftkvv1.InstallSnapshotRequest{
		Term:              1,
		LeaderId:          "n2",
		LastIncludedIndex: 8,
		LastIncludedTerm:  1,
		Membership: []*raftkvv1.Member{
			{Id: "n1", Role: raftkvv1.MemberRole_MEMBER_ROLE_VOTER},
			{Id: "n2", Role: raftkvv1.MemberRole_MEMBER_ROLE_VOTER},
		},
		Data: []byte("remote-8"),
		Done: true,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), isResp.GetTerm())

	// Release stale local save (4): must be ignored without rolling back 8 or calling CompactWAL(4).
	close(releaseLocal)
	require.NoError(t, <-errCh)

	st, err := n.Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(8), st.SnapshotIndex)
	require.Equal(t, []uint64{8}, store.compactedIndices())
}

type gatedLocalAndInstantInstallStorage struct {
	Storage
	localIndex   uint64
	localStarted chan struct{}
	localOnce    *sync.Once
	releaseLocal chan struct{}
	mu           sync.Mutex
	compacts     []uint64
}

func (g *gatedLocalAndInstantInstallStorage) SaveSnapshot(snap snapshot.Snapshot) error {
	if snap.Header.Index == g.localIndex {
		g.localOnce.Do(func() { close(g.localStarted) })
		<-g.releaseLocal
	}
	return g.Storage.SaveSnapshot(snap)
}

func (g *gatedLocalAndInstantInstallStorage) CompactWAL(upToIndex uint64) error {
	g.mu.Lock()
	g.compacts = append(g.compacts, upToIndex)
	g.mu.Unlock()
	return g.Storage.CompactWAL(upToIndex)
}

func (g *gatedLocalAndInstantInstallStorage) compactedIndices() []uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]uint64, len(g.compacts))
	copy(out, g.compacts)
	return out
}

type releaseSnapshotStorage struct {
	Storage
	mu        sync.Mutex
	calls     int
	startedCh chan struct{}
	releaseCh chan struct{}
}

func (r *releaseSnapshotStorage) SaveSnapshot(snap snapshot.Snapshot) error {
	r.mu.Lock()
	r.calls++
	st := r.startedCh
	r.startedCh = nil
	rel := r.releaseCh
	r.mu.Unlock()
	if st != nil {
		close(st)
	}
	if rel != nil {
		<-rel
	}
	return r.Storage.SaveSnapshot(snap)
}

func (r *releaseSnapshotStorage) saveCalls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func TestInstallSnapshotConcurrentLeaderChangeDuplicateAndAppendEntries(t *testing.T) {
	t.Parallel()

	t.Run("DuplicateCoalescedAndNotAckedEarly", func(t *testing.T) {
		t.Parallel()
		net := transport.NewSimNet(testSeed(t), clock.NewReal())
		defer net.Close()
		fwd := &lateHandler{}
		tr := net.Register("n1", fwd)

		started := make(chan struct{})
		release := make(chan struct{})
		st := &releaseSnapshotStorage{Storage: NewMemStorage(), startedCh: started, releaseCh: release}

		n, err := NewNode(Config{
			ID:                 "n1",
			Peers:              []snapshot.Member{{ID: "n1", Role: snapshot.MemberVoter}, {ID: "n2", Role: snapshot.MemberVoter}},
			HeartbeatInterval:  30 * time.Millisecond,
			ElectionTimeoutMin: 300 * time.Millisecond,
			ElectionTimeoutMax: 600 * time.Millisecond,
			Clock:              clock.NewReal(),
			Transport:          tr,
			Storage:            st,
		})
		require.NoError(t, err)
		fwd.set(n)
		n.Start()
		defer func() {
			select {
			case <-release:
			default:
				close(release)
			}
			n.Stop()
		}()

		req := &raftkvv1.InstallSnapshotRequest{
			Term:              1,
			LeaderId:          "n2",
			LastIncludedIndex: 6,
			LastIncludedTerm:  1,
			Membership: []*raftkvv1.Member{
				{Id: "n1", Role: raftkvv1.MemberRole_MEMBER_ROLE_VOTER},
				{Id: "n2", Role: raftkvv1.MemberRole_MEMBER_ROLE_VOTER},
			},
			Data: []byte("dup-snap"),
			Done: true,
		}

		res1 := make(chan error, 1)
		go func() {
			_, rErr := n.HandleInstallSnapshot(context.Background(), req)
			res1 <- rErr
		}()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("first SaveSnapshot did not start")
		}

		// Duplicate request during save must wait for durability (no early ack, no 2nd SaveSnapshot).
		res2 := make(chan error, 1)
		go func() {
			_, rErr := n.HandleInstallSnapshot(context.Background(), req)
			res2 <- rErr
		}()

		time.Sleep(80 * time.Millisecond)
		select {
		case rErr := <-res1:
			t.Fatalf("first InstallSnapshot replied before durable: %v", rErr)
		case rErr := <-res2:
			t.Fatalf("duplicate InstallSnapshot replied before durable: %v", rErr)
		default:
		}
		require.Equal(t, 1, st.saveCalls())

		close(release)
		require.NoError(t, <-res1)
		require.NoError(t, <-res2)
		require.Equal(t, 1, st.saveCalls())

		status, err := n.Status(context.Background())
		require.NoError(t, err)
		require.Equal(t, uint64(6), status.SnapshotIndex)
	})

	t.Run("LeaderChangeHigherTermDuringSave", func(t *testing.T) {
		t.Parallel()
		net := transport.NewSimNet(testSeed(t), clock.NewReal())
		defer net.Close()
		fwd := &lateHandler{}
		tr := net.Register("n1", fwd)

		started := make(chan struct{})
		release := make(chan struct{})
		st := &releaseSnapshotStorage{Storage: NewMemStorage(), startedCh: started, releaseCh: release}

		n, err := NewNode(Config{
			ID:                 "n1",
			Peers:              []snapshot.Member{{ID: "n1", Role: snapshot.MemberVoter}, {ID: "n2", Role: snapshot.MemberVoter}, {ID: "n3", Role: snapshot.MemberVoter}},
			HeartbeatInterval:  30 * time.Millisecond,
			ElectionTimeoutMin: 300 * time.Millisecond,
			ElectionTimeoutMax: 600 * time.Millisecond,
			Clock:              clock.NewReal(),
			Transport:          tr,
			Storage:            st,
		})
		require.NoError(t, err)
		fwd.set(n)
		n.Start()
		defer func() {
			select {
			case <-release:
			default:
				close(release)
			}
			n.Stop()
		}()

		type rpcOut struct {
			resp *raftkvv1.InstallSnapshotResponse
			err  error
		}
		outCh := make(chan rpcOut, 1)
		go func() {
			resp, rErr := n.HandleInstallSnapshot(context.Background(), &raftkvv1.InstallSnapshotRequest{
				Term:              1,
				LeaderId:          "n2",
				LastIncludedIndex: 5,
				LastIncludedTerm:  1,
				Data:              []byte("term1-snap"),
				Done:              true,
			})
			outCh <- rpcOut{resp: resp, err: rErr}
		}()

		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("SaveSnapshot did not start")
		}

		// Higher term leader n3 takes over while Term 1 snapshot save is running.
		aeResp, err := n.HandleAppendEntries(context.Background(), &raftkvv1.AppendEntriesRequest{
			Term:     2,
			LeaderId: "n3",
		})
		require.NoError(t, err)
		require.True(t, aeResp.GetSuccess())

		close(release)
		out := <-outCh
		require.NoError(t, out.err)
		require.Equal(t, uint64(2), out.resp.GetTerm(), "must return new Term 2 so old leader steps down")

		status, err := n.Status(context.Background())
		require.NoError(t, err)
		require.Equal(t, uint64(2), status.Term)
		require.Equal(t, "n3", status.LeaderID)
		require.Equal(t, uint64(0), status.SnapshotIndex, "stale term-1 snapshot must not install after term changed")
	})

	t.Run("AppendEntriesAdvancesCommitPastSnapDuringSave", func(t *testing.T) {
		t.Parallel()
		net := transport.NewSimNet(testSeed(t), clock.NewReal())
		defer net.Close()
		fwd := &lateHandler{}
		tr := net.Register("n1", fwd)

		started := make(chan struct{})
		release := make(chan struct{})
		st := &releaseSnapshotStorage{Storage: NewMemStorage(), startedCh: started, releaseCh: release}

		n, err := NewNode(Config{
			ID:                 "n1",
			Peers:              []snapshot.Member{{ID: "n1", Role: snapshot.MemberVoter}, {ID: "n2", Role: snapshot.MemberVoter}},
			HeartbeatInterval:  30 * time.Millisecond,
			ElectionTimeoutMin: 300 * time.Millisecond,
			ElectionTimeoutMax: 600 * time.Millisecond,
			Clock:              clock.NewReal(),
			Transport:          tr,
			Storage:            st,
		})
		require.NoError(t, err)
		fwd.set(n)
		n.Start()
		defer func() {
			select {
			case <-release:
			default:
				close(release)
			}
			n.Stop()
		}()

		outCh := make(chan error, 1)
		go func() {
			_, rErr := n.HandleInstallSnapshot(context.Background(), &raftkvv1.InstallSnapshotRequest{
				Term:              1,
				LeaderId:          "n2",
				LastIncludedIndex: 4,
				LastIncludedTerm:  1,
				Data:              []byte("snap-4"),
				Done:              true,
			})
			outCh <- rErr
		}()

		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("SaveSnapshot did not start")
		}

		var entries []*raftkvv1.LogEntry
		for i := uint64(1); i <= 6; i++ {
			entries = append(entries, &raftkvv1.LogEntry{Index: i, Term: 1, Kind: raftkvv1.EntryKind_ENTRY_KIND_NORMAL, Data: []byte("k")})
		}
		aeResp, err := n.HandleAppendEntries(context.Background(), &raftkvv1.AppendEntriesRequest{
			Term:         1,
			LeaderId:     "n2",
			Entries:      entries,
			LeaderCommit: 6,
		})
		require.NoError(t, err)
		require.True(t, aeResp.GetSuccess())

		close(release)
		require.NoError(t, <-outCh)

		status, err := n.Status(context.Background())
		require.NoError(t, err)
		require.Equal(t, uint64(6), status.CommitIndex)
		require.Equal(t, uint64(6), status.LastLogIndex)
		require.Equal(t, uint64(0), status.SnapshotIndex, "must not overwrite committed entries 1..6 with older snapshot 4")
	})
}

func TestStopDuringBackgroundSnapshotSaveNoHangNoLeak(t *testing.T) {
	t.Parallel()

	t.Run("LocalSnapshot", func(t *testing.T) {
		t.Parallel()
		net := transport.NewSimNet(testSeed(t), clock.NewReal())
		defer net.Close()
		fwd := &lateHandler{}
		tr := net.Register("n1", fwd)

		started := make(chan struct{})
		var once sync.Once
		st := &blockingSnapshotStorage{
			Storage:   NewMemStorage(),
			delay:     200 * time.Millisecond,
			startedCh: started,
			startOnce: &once,
		}
		n, err := NewNode(Config{
			ID:        "n1",
			Peers:     []snapshot.Member{{ID: "n1", Role: snapshot.MemberVoter}},
			Clock:     clock.NewReal(),
			Transport: tr,
			Storage:   st,
		})
		require.NoError(t, err)
		fwd.set(n)
		n.Start()

		require.Eventually(t, func() bool {
			status, sErr := n.Status(context.Background())
			return sErr == nil && status.Role == RoleLeader
		}, 2*time.Second, 10*time.Millisecond)
		idx, _, err := n.Propose(context.Background(), wal.EntryNormal, []byte("x"))
		require.NoError(t, err)

		snapDone := make(chan error, 1)
		go func() {
			snapDone <- n.Snapshot(context.Background(), idx, []byte("body"))
		}()
		<-started

		stopDone := make(chan struct{})
		go func() {
			n.Stop()
			close(stopDone)
		}()
		require.ErrorIs(t, <-snapDone, ErrNodeStopped)
		select {
		case <-stopDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Stop() hung while local snapshot save was in flight")
		}
	})

	t.Run("InstallSnapshot", func(t *testing.T) {
		t.Parallel()
		net := transport.NewSimNet(testSeed(t), clock.NewReal())
		defer net.Close()
		fwd := &lateHandler{}
		tr := net.Register("n1", fwd)

		started := make(chan struct{})
		var once sync.Once
		st := &blockingSnapshotStorage{
			Storage:   NewMemStorage(),
			delay:     200 * time.Millisecond,
			startedCh: started,
			startOnce: &once,
		}
		n, err := NewNode(Config{
			ID:        "n1",
			Peers:     []snapshot.Member{{ID: "n1", Role: snapshot.MemberVoter}, {ID: "n2", Role: snapshot.MemberVoter}},
			Clock:     clock.NewReal(),
			Transport: tr,
			Storage:   st,
		})
		require.NoError(t, err)
		fwd.set(n)
		n.Start()

		isDone := make(chan error, 1)
		go func() {
			_, rErr := n.HandleInstallSnapshot(context.Background(), &raftkvv1.InstallSnapshotRequest{
				Term:              1,
				LeaderId:          "n2",
				LastIncludedIndex: 5,
				LastIncludedTerm:  1,
				Data:              []byte("body"),
				Done:              true,
			})
			isDone <- rErr
		}()
		<-started

		stopDone := make(chan struct{})
		go func() {
			n.Stop()
			close(stopDone)
		}()
		require.ErrorIs(t, <-isDone, ErrNodeStopped)
		select {
		case <-stopDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Stop() hung while InstallSnapshot save was in flight")
		}
	})
}

func TestSnapshotCrashRecoveryAllStages(t *testing.T) {
	t.Parallel()

	members := []snapshot.Member{
		{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter},
	}

	makeEntries := func(from, to, term uint64) []wal.Entry {
		var out []wal.Entry
		for i := from; i <= to; i++ {
			out = append(out, wal.Entry{
				Index: i,
				Term:  term,
				Kind:  wal.EntryNormal,
				Data:  []byte(fmt.Sprintf("val-%d", i)),
			})
		}
		return out
	}

	openNodeFromDir := func(t *testing.T, dir string) (*Node, *wal.WAL, *snapshot.Store) {
		t.Helper()
		w, rec, err := wal.Open(wal.Options{
			Dir:         filepath.Join(dir, "wal"),
			SegmentSize: 128,
			SyncPolicy:  wal.SyncAlways,
		})
		require.NoError(t, err)
		snaps, err := snapshot.NewStore(filepath.Join(dir, "snap"), 2, nil)
		require.NoError(t, err)
		ws, err := NewWALStorage(w, rec, snaps)
		require.NoError(t, err)

		net := transport.NewSimNet(testSeed(t), clock.NewReal())
		t.Cleanup(net.Close)
		fwd := &lateHandler{}
		tr := net.Register("n1", fwd)

		n, err := NewNode(Config{
			ID:        "n1",
			Peers:     members,
			Clock:     clock.NewReal(),
			Transport: tr,
			Storage:   ws,
		})
		require.NoError(t, err)
		fwd.set(n)
		return n, w, snaps
	}

	// Stage 1: Crash before save / leftover *.tmp file only.
	t.Run("BeforeSaveWithLeftoverTmp", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		w, _, err := wal.Open(wal.Options{Dir: filepath.Join(dir, "wal"), SegmentSize: 128, SyncPolicy: wal.SyncAlways})
		require.NoError(t, err)
		require.NoError(t, w.SaveHardState(wal.HardState{Term: 1, VotedFor: "n1", CommitIndex: 4}))
		require.NoError(t, w.AppendEntries(makeEntries(1, 4, 1)))
		require.NoError(t, w.Close())

		snapDir := filepath.Join(dir, "snap")
		require.NoError(t, os.MkdirAll(snapDir, 0o750))
		tmpPath := filepath.Join(snapDir, snapshot.Filename(1, 3)+".tmp")
		require.NoError(t, os.WriteFile(tmpPath, []byte("partial-temp"), 0o600))

		n, openedW, _ := openNodeFromDir(t, dir)
		defer func() { require.NoError(t, openedW.Close()) }()
		require.Equal(t, uint64(0), n.snapshotIndex)
		require.Equal(t, uint64(4), n.commitIndex)
		require.Len(t, n.entries, 4)
	})

	// Stage 2: Crash right after atomic rename (snapshot durable, no WAL SnapshotMarker yet).
	t.Run("AfterRenameBeforeWALMarker", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		w, _, err := wal.Open(wal.Options{Dir: filepath.Join(dir, "wal"), SegmentSize: 128, SyncPolicy: wal.SyncAlways})
		require.NoError(t, err)
		require.NoError(t, w.SaveHardState(wal.HardState{Term: 1, VotedFor: "n1", CommitIndex: 5}))
		require.NoError(t, w.AppendEntries(makeEntries(1, 5, 1)))
		require.NoError(t, w.Close())

		snaps, err := snapshot.NewStore(filepath.Join(dir, "snap"), 2, nil)
		require.NoError(t, err)
		_, err = snaps.Save(snapshot.Snapshot{
			Header: snapshot.Header{Index: 3, Term: 1, Membership: members},
			Body:   []byte("snap-3-body"),
		})
		require.NoError(t, err)

		n, openedW, _ := openNodeFromDir(t, dir)
		defer func() { require.NoError(t, openedW.Close()) }()
		require.Equal(t, uint64(3), n.snapshotIndex)
		require.Equal(t, uint64(5), n.commitIndex)
		require.Len(t, n.entries, 2)
		require.Equal(t, uint64(4), n.entries[0].Index)
		require.Equal(t, uint64(5), n.entries[1].Index)
		require.NotNil(t, n.latestSnap)
		require.Equal(t, []byte("snap-3-body"), n.latestSnap.Body)
	})

	// Stage 3: Crash after WAL SnapshotMarker, before CompactWAL (old WAL segments still present).
	t.Run("AfterWALMarkerBeforeCompaction", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		w, rec, err := wal.Open(wal.Options{Dir: filepath.Join(dir, "wal"), SegmentSize: 128, SyncPolicy: wal.SyncAlways})
		require.NoError(t, err)
		snaps, err := snapshot.NewStore(filepath.Join(dir, "snap"), 2, nil)
		require.NoError(t, err)
		ws, err := NewWALStorage(w, rec, snaps)
		require.NoError(t, err)

		require.NoError(t, ws.SaveHardState(wal.HardState{Term: 1, VotedFor: "n1", CommitIndex: 6}))
		require.NoError(t, ws.AppendEntries(makeEntries(1, 6, 1)))
		require.NoError(t, ws.SaveSnapshot(snapshot.Snapshot{
			Header: snapshot.Header{Index: 4, Term: 1, Membership: members},
			Body:   []byte("snap-4-body"),
		}))
		// Crash before CompactWAL: multiple WAL segments remain on disk.
		segsBefore := w.SegmentFiles()
		require.Greater(t, len(segsBefore), 1)
		require.NoError(t, ws.Close())

		n, openedW, _ := openNodeFromDir(t, dir)
		defer func() { require.NoError(t, openedW.Close()) }()
		require.Equal(t, uint64(4), n.snapshotIndex)
		require.Equal(t, uint64(6), n.commitIndex)
		require.Len(t, n.entries, 2)
		require.Equal(t, uint64(5), n.entries[0].Index)
		require.Equal(t, uint64(6), n.entries[1].Index)
	})

	// Stage 4: Crash after CompactWAL, plus InstallSnapshot crash before TruncateAfter(0).
	t.Run("AfterCompactionAndDivergentSuffix", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		w, rec, err := wal.Open(wal.Options{Dir: filepath.Join(dir, "wal"), SegmentSize: 128, SyncPolicy: wal.SyncAlways})
		require.NoError(t, err)
		snaps, err := snapshot.NewStore(filepath.Join(dir, "snap"), 2, nil)
		require.NoError(t, err)
		ws, err := NewWALStorage(w, rec, snaps)
		require.NoError(t, err)

		require.NoError(t, ws.SaveHardState(wal.HardState{Term: 1, VotedFor: "n1", CommitIndex: 4}))
		require.NoError(t, ws.AppendEntries(makeEntries(1, 8, 1)))
		require.NoError(t, ws.SaveSnapshot(snapshot.Snapshot{
			Header: snapshot.Header{Index: 5, Term: 1, Membership: members},
			Body:   []byte("snap-5-body"),
		}))
		require.NoError(t, ws.CompactWAL(5))
		require.NoError(t, ws.Close())

		n, openedW, _ := openNodeFromDir(t, dir)
		require.Equal(t, uint64(5), n.snapshotIndex)
		require.Equal(t, uint64(5), n.commitIndex)
		require.Len(t, n.entries, 3)
		require.NoError(t, openedW.Close())

		// Also verify InstallSnapshot crash before TruncateAfter(0) discards stale Term 1 suffix.
		dir2 := t.TempDir()
		w2, rec2, err := wal.Open(wal.Options{Dir: filepath.Join(dir2, "wal"), SegmentSize: 128, SyncPolicy: wal.SyncAlways})
		require.NoError(t, err)
		snaps2, err := snapshot.NewStore(filepath.Join(dir2, "snap"), 2, nil)
		require.NoError(t, err)
		ws2, err := NewWALStorage(w2, rec2, snaps2)
		require.NoError(t, err)
		require.NoError(t, ws2.SaveHardState(wal.HardState{Term: 2, CommitIndex: 3}))
		require.NoError(t, ws2.AppendEntries(makeEntries(1, 8, 1)))
		require.NoError(t, ws2.SaveSnapshot(snapshot.Snapshot{
			Header: snapshot.Header{Index: 5, Term: 2, Membership: members},
			Body:   []byte("snap-5-term2"),
		}))
		require.NoError(t, ws2.Close())

		n2, openedW2, _ := openNodeFromDir(t, dir2)
		defer func() { require.NoError(t, openedW2.Close()) }()
		require.Equal(t, uint64(5), n2.snapshotIndex)
		require.Equal(t, uint64(2), n2.snapshotTerm)
		require.Empty(t, n2.entries, "conflicting Term 1 entries after Term 2 snapshot must be discarded on recovery")
	})
}

type timeoutEmptyAppendToPeer struct {
	transport.Transport
	target string
}

func (w *timeoutEmptyAppendToPeer) SendAppendEntries(ctx context.Context, peerID string, req *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error) {
	if peerID == w.target && len(req.GetEntries()) == 0 {
		return nil, context.DeadlineExceeded
	}
	return w.Transport.SendAppendEntries(ctx, peerID, req)
}

func TestUnconfirmedAppendTimeoutFallsBackToInstallSnapshot(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)
	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", RaftAddr: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", RaftAddr: "n3", Role: snapshot.MemberVoter},
	}

	net := transport.NewSimNet(seed, nil)
	defer net.Close()

	stores := make(map[string]*MemStorage, 3)
	fwds := make(map[string]*lateHandler, 3)
	nodes := make(map[string]*Node, 3)
	for i, id := range ids {
		stores[id] = NewMemStorage()
		fwds[id] = &lateHandler{}
		baseTr := net.Register(id, fwds[id])
		for _, p := range ids {
			if p != id {
				baseTr.AddPeer(p, p)
			}
		}
		var tr transport.Transport = baseTr
		if id != "n3" {
			tr = &timeoutEmptyAppendToPeer{Transport: baseTr, target: "n3"}
		}
		n, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  25 * time.Millisecond,
			ElectionTimeoutMin: 150 * time.Millisecond,
			ElectionTimeoutMax: 300 * time.Millisecond,
			RPCTimeout:         50 * time.Millisecond,
			AppendTimeout:      100 * time.Millisecond,
			Seed:               seed + int64(i+1)*19,
			Clock:              clock.NewReal(),
			Transport:          tr,
			Storage:            stores[id],
		})
		require.NoError(t, err)
		fwds[id].set(n)
		nodes[id] = n
	}

	// Isolate n3 until quorum commits & compacts so entries 1..7 cannot slip into n3.inboundCh.
	net.Isolate("n3")

	nodes["n1"].Start()
	nodes["n2"].Start()
	nodes["n3"].Start()
	defer nodes["n1"].Stop()
	defer nodes["n2"].Stop()
	defer nodes["n3"].Stop()

	var leaderID string
	require.Eventually(t, func() bool {
		for _, id := range []string{"n1", "n2"} {
			st, err := nodes[id].Status(context.Background())
			if err == nil && st.Role == RoleLeader {
				leaderID = id
				return true
			}
		}
		return false
	}, 3*time.Second, 15*time.Millisecond)

	var snapIdx uint64
	for i := range 5 {
		idx, _, err := nodes[leaderID].Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("item-%d", i)))
		require.NoError(t, err)
		snapIdx = idx
	}
	other := "n2"
	if leaderID == "n2" {
		other = "n1"
	}
	require.Eventually(t, func() bool {
		st, err := nodes[other].Status(context.Background())
		return err == nil && st.CommitIndex >= snapIdx
	}, 3*time.Second, 15*time.Millisecond)
	require.NoError(t, nodes[leaderID].Snapshot(context.Background(), snapIdx, []byte("compacted-state")))
	require.NoError(t, nodes[other].Snapshot(context.Background(), snapIdx, []byte("compacted-state")))

	// Transfer leadership so the new leader initializes nextIndex[n3] = lastIdx + 1
	// where lastIdx == snapshotIndex + 1 (just the new NoOp, or snapshot at NoOp).
	// Also compact the new NoOp on other so nextIdx == snapshotIndex + 1 and only empty
	// heartbeats can be sent to n3!
	_, xferErr := nodes[leaderID].TransferLeadership(context.Background(), other)
	require.NoError(t, xferErr)
	var newLeaderSnap uint64
	require.Eventually(t, func() bool {
		st, err := nodes[other].Status(context.Background())
		if err == nil && st.Role == RoleLeader {
			newLeaderSnap = st.LastLogIndex
			return true
		}
		return false
	}, 3*time.Second, 15*time.Millisecond)
	require.Eventually(t, func() bool {
		st, err := nodes[other].Status(context.Background())
		return err == nil && st.CommitIndex >= newLeaderSnap
	}, 3*time.Second, 15*time.Millisecond)
	require.NoError(t, nodes[other].Snapshot(context.Background(), newLeaderSnap, []byte("compacted-state")))

	// Heal network: n3 has empty log, and every empty AppendEntries(prevLogIndex=snapshotIndex)
	// times out, so leader must step back nextIndex below snapshotIndex and install the snapshot.
	net.Heal()

	require.Eventually(t, func() bool {
		st, err := nodes["n3"].Status(context.Background())
		return err == nil && st.SnapshotIndex >= newLeaderSnap
	}, 3*time.Second, 20*time.Millisecond, "leader failed to fall back from timed-out unconfirmed AppendEntries to InstallSnapshot")
}
