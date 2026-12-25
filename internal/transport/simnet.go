package transport

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/clock"
)

// LinkRule configures fault injection between nodes in SimNet.
type LinkRule struct {
	Disconnected  bool
	DropRate      float64
	MinDelay      time.Duration
	MaxDelay      time.Duration
	ReorderRate   float64
	ReorderDelay  time.Duration
	DuplicateRate float64
}

// SimStats tracks simulated network delivery counters.
type SimStats struct {
	Sent       uint64
	Delivered  uint64
	Dropped    uint64
	Duplicated uint64
}

type linkKey struct {
	from string
	to   string
}

// SimNet is a deterministic, seeded in-memory network supporting packet drops,
// delay ranges, reordering, duplication, and symmetric/asymmetric partitions.
type SimNet struct {
	mu          sync.RWMutex
	rng         *rand.Rand
	clk         clock.Clock
	handlers    map[string]Handler
	transports  map[string]*SimTransport
	defaultRule LinkRule
	rules       map[linkKey]LinkRule
	closed      bool
	stopCh      chan struct{}
	wg          sync.WaitGroup

	sent       atomic.Uint64
	delivered  atomic.Uint64
	dropped    atomic.Uint64
	duplicated atomic.Uint64
}

// NewSimNet constructs a deterministic simulated network from seed and optional clk.
// If clk is nil, a RealClock is used.
func NewSimNet(seed int64, clk clock.Clock) *SimNet {
	if clk == nil {
		clk = clock.NewReal()
	}
	u := uint64(seed) //nolint:gosec // bit-exact seed conversion for deterministic PRNG
	return &SimNet{
		rng:        rand.New(rand.NewPCG(u, u^0x9e3779b97f4a7c15)), //nolint:gosec // deterministic seeded PRNG for tests, not crypto
		clk:        clk,
		handlers:   make(map[string]Handler),
		transports: make(map[string]*SimTransport),
		rules:      make(map[linkKey]LinkRule),
		stopCh:     make(chan struct{}),
	}
}

// Register attaches a node handler to the simulated network and returns its Transport.
func (n *SimNet) Register(nodeID string, handler Handler) *SimTransport {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[nodeID] = handler
	t := &SimTransport{
		net:    n,
		nodeID: nodeID,
		peers:  make(map[string]struct{}),
	}
	n.transports[nodeID] = t
	return t
}

// Unregister detaches a node handler (simulating node crash/shutdown).
func (n *SimNet) Unregister(nodeID string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlers, nodeID)
}

// SetDefaultRule applies a default fault-injection rule for links without an explicit rule.
func (n *SimNet) SetDefaultRule(rule LinkRule) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.defaultRule = rule
}

// SetLinkRule sets a directed fault-injection rule from -> to (supports asymmetric partitions).
func (n *SimNet) SetLinkRule(from, to string, rule LinkRule) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.rules[linkKey{from: from, to: to}] = rule
}

// Partition disconnects all traffic in both directions between groupA and groupB.
func (n *SimNet) Partition(groupA, groupB []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, a := range groupA {
		for _, b := range groupB {
			rAB := n.rules[linkKey{from: a, to: b}]
			rAB.Disconnected = true
			n.rules[linkKey{from: a, to: b}] = rAB

			rBA := n.rules[linkKey{from: b, to: a}]
			rBA.Disconnected = true
			n.rules[linkKey{from: b, to: a}] = rBA
		}
	}
}

// Isolate disconnects nodeID from all other registered nodes in both directions.
func (n *SimNet) Isolate(nodeID string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for id := range n.transports {
		if id == nodeID {
			continue
		}
		rOut := n.rules[linkKey{from: nodeID, to: id}]
		rOut.Disconnected = true
		n.rules[linkKey{from: nodeID, to: id}] = rOut

		rIn := n.rules[linkKey{from: id, to: nodeID}]
		rIn.Disconnected = true
		n.rules[linkKey{from: id, to: nodeID}] = rIn
	}
}

// Heal removes all link-specific overrides, restoring defaultRule connectivity.
func (n *SimNet) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.rules)
}

// Stats returns cumulative delivery statistics for the simulated network.
func (n *SimNet) Stats() SimStats {
	return SimStats{
		Sent:       n.sent.Load(),
		Delivered:  n.delivered.Load(),
		Dropped:    n.dropped.Load(),
		Duplicated: n.duplicated.Load(),
	}
}

// Close shuts down the simulated network and waits for in-flight RPC deliveries.
func (n *SimNet) Close() {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	n.closed = true
	close(n.stopCh)
	n.mu.Unlock()
	n.wg.Wait()
}

func (n *SimNet) sampleDelivery(from, to string) (Handler, time.Duration, bool, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.closed {
		return nil, 0, false, false
	}

	rule, ok := n.rules[linkKey{from: from, to: to}]
	if !ok {
		rule = n.defaultRule
	}

	if rule.Disconnected {
		return nil, 0, false, false
	}

	if rule.DropRate > 0 && n.rng.Float64() < rule.DropRate {
		return nil, 0, false, false
	}

	handler, exists := n.handlers[to]
	if !exists {
		return nil, 0, false, false
	}

	delay := rule.MinDelay
	if rule.MaxDelay > rule.MinDelay {
		span := rule.MaxDelay - rule.MinDelay
		delay += time.Duration(n.rng.Int64N(int64(span) + 1))
	}
	if rule.ReorderRate > 0 && n.rng.Float64() < rule.ReorderRate {
		extra := rule.ReorderDelay
		if extra <= 0 {
			extra = 25 * time.Millisecond
		}
		delay += extra
	}

	dup := rule.DuplicateRate > 0 && n.rng.Float64() < rule.DuplicateRate
	return handler, delay, dup, true
}

func (n *SimNet) sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	tm := n.clk.NewTimer(d)
	defer tm.Stop()

	select {
	case <-tm.C():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopCh:
		return ErrTransportStopped
	}
}

func (n *SimNet) deliverRPC(
	ctx context.Context,
	from, to string,
	call func(context.Context, Handler) (proto.Message, error),
) (proto.Message, error) {
	n.sent.Add(1)
	handler, delay, dup, ok := n.sampleDelivery(from, to)
	if !ok {
		n.dropped.Add(1)
		return nil, ErrPacketDropped
	}

	if err := n.sleepContext(ctx, delay); err != nil {
		return nil, err
	}

	if dup {
		n.duplicated.Add(1)
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			if _, derr := call(ctx, handler); derr != nil {
				return
			}
		}()
	}

	resp, err := call(ctx, handler)
	if err != nil {
		return nil, err
	}

	// Check reverse link for response delivery (supports asymmetric partition).
	_, respDelay, _, respOK := n.sampleDelivery(to, from)
	if !respOK {
		n.dropped.Add(1)
		return nil, ErrPacketDropped
	}
	if err := n.sleepContext(ctx, respDelay); err != nil {
		return nil, err
	}

	n.delivered.Add(1)
	return proto.Clone(resp), nil
}

// SimTransport implements Transport over a SimNet for a single node.
type SimTransport struct {
	net     *SimNet
	nodeID  string
	mu      sync.RWMutex
	peers   map[string]struct{}
	stopped atomic.Bool
}

// Start marks the simulated transport active.
func (s *SimTransport) Start() error {
	s.stopped.Store(false)
	return nil
}

// Stop marks the simulated transport stopped and unregisters its handler.
func (s *SimTransport) Stop() error {
	s.stopped.Store(true)
	s.net.Unregister(s.nodeID)
	return nil
}

// AddPeer registers a peer ID with this simulated transport.
func (s *SimTransport) AddPeer(id, _ string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.peers[id] = struct{}{}
}

// RemovePeer removes a peer ID from this simulated transport.
func (s *SimTransport) RemovePeer(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.peers, id)
}

func (s *SimTransport) checkReady(peerID string) error {
	if s.stopped.Load() {
		return ErrTransportStopped
	}
	s.mu.RLock()
	_, ok := s.peers[peerID]
	s.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: %s", ErrPeerNotFound, peerID)
	}
	return nil
}

// SendRequestVote delivers a RequestVote RPC across SimNet.
func (s *SimTransport) SendRequestVote(ctx context.Context, peerID string, req *raftkvv1.RequestVoteRequest) (*raftkvv1.RequestVoteResponse, error) {
	if err := s.checkReady(peerID); err != nil {
		return nil, err
	}
	cloned, ok := proto.Clone(req).(*raftkvv1.RequestVoteRequest)
	if !ok {
		return nil, fmt.Errorf("transport: unexpected clone type %T", req)
	}
	msg, err := s.net.deliverRPC(ctx, s.nodeID, peerID, func(c context.Context, h Handler) (proto.Message, error) {
		return h.HandleRequestVote(c, cloned)
	})
	if err != nil {
		return nil, err
	}
	resp, ok := msg.(*raftkvv1.RequestVoteResponse)
	if !ok {
		return nil, fmt.Errorf("transport: unexpected response type %T", msg)
	}
	return resp, nil
}

// SendPreVote delivers a PreVote RPC across SimNet.
func (s *SimTransport) SendPreVote(ctx context.Context, peerID string, req *raftkvv1.PreVoteRequest) (*raftkvv1.PreVoteResponse, error) {
	if err := s.checkReady(peerID); err != nil {
		return nil, err
	}
	cloned, ok := proto.Clone(req).(*raftkvv1.PreVoteRequest)
	if !ok {
		return nil, fmt.Errorf("transport: unexpected clone type %T", req)
	}
	msg, err := s.net.deliverRPC(ctx, s.nodeID, peerID, func(c context.Context, h Handler) (proto.Message, error) {
		return h.HandlePreVote(c, cloned)
	})
	if err != nil {
		return nil, err
	}
	resp, ok := msg.(*raftkvv1.PreVoteResponse)
	if !ok {
		return nil, fmt.Errorf("transport: unexpected response type %T", msg)
	}
	return resp, nil
}

// SendAppendEntries delivers an AppendEntries RPC across SimNet.
func (s *SimTransport) SendAppendEntries(ctx context.Context, peerID string, req *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error) {
	if err := s.checkReady(peerID); err != nil {
		return nil, err
	}
	cloned, ok := proto.Clone(req).(*raftkvv1.AppendEntriesRequest)
	if !ok {
		return nil, fmt.Errorf("transport: unexpected clone type %T", req)
	}
	msg, err := s.net.deliverRPC(ctx, s.nodeID, peerID, func(c context.Context, h Handler) (proto.Message, error) {
		return h.HandleAppendEntries(c, cloned)
	})
	if err != nil {
		return nil, err
	}
	resp, ok := msg.(*raftkvv1.AppendEntriesResponse)
	if !ok {
		return nil, fmt.Errorf("transport: unexpected response type %T", msg)
	}
	return resp, nil
}

// SendInstallSnapshot delivers an InstallSnapshot RPC across SimNet.
func (s *SimTransport) SendInstallSnapshot(ctx context.Context, peerID string, req *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error) {
	if err := s.checkReady(peerID); err != nil {
		return nil, err
	}
	cloned, ok := proto.Clone(req).(*raftkvv1.InstallSnapshotRequest)
	if !ok {
		return nil, fmt.Errorf("transport: unexpected clone type %T", req)
	}
	msg, err := s.net.deliverRPC(ctx, s.nodeID, peerID, func(c context.Context, h Handler) (proto.Message, error) {
		return h.HandleInstallSnapshot(c, cloned)
	})
	if err != nil {
		return nil, err
	}
	resp, ok := msg.(*raftkvv1.InstallSnapshotResponse)
	if !ok {
		return nil, fmt.Errorf("transport: unexpected response type %T", msg)
	}
	return resp, nil
}

// SendTimeoutNow delivers a TimeoutNow RPC across SimNet.
func (s *SimTransport) SendTimeoutNow(ctx context.Context, peerID string, req *raftkvv1.TimeoutNowRequest) (*raftkvv1.TimeoutNowResponse, error) {
	if err := s.checkReady(peerID); err != nil {
		return nil, err
	}
	cloned, ok := proto.Clone(req).(*raftkvv1.TimeoutNowRequest)
	if !ok {
		return nil, fmt.Errorf("transport: unexpected clone type %T", req)
	}
	msg, err := s.net.deliverRPC(ctx, s.nodeID, peerID, func(c context.Context, h Handler) (proto.Message, error) {
		return h.HandleTimeoutNow(c, cloned)
	})
	if err != nil {
		return nil, err
	}
	resp, ok := msg.(*raftkvv1.TimeoutNowResponse)
	if !ok {
		return nil, fmt.Errorf("transport: unexpected response type %T", msg)
	}
	return resp, nil
}
