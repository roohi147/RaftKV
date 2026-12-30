package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/clock"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/transport"
	"github.com/roohi147/raftkv/internal/wal"
)

const (
	defaultHeartbeatInterval  = 50 * time.Millisecond
	defaultElectionTimeoutMin = 300 * time.Millisecond
	defaultElectionTimeoutMax = 600 * time.Millisecond
	defaultRPCTimeout         = 120 * time.Millisecond
	defaultAppendTimeout      = 2 * time.Second
	defaultMaxAppendEntries   = 512
	defaultMaxAppendBytes     = 1024 * 1024
	defaultMaxInflightAppends = 64
	defaultSnapshotThreshold  = 10000
	maxDeferredSnapshotBytes  = 256 * 1024 * 1024
	appendErrWarnInterval     = 2 * time.Second
	inboundQueueSize          = 512
)

type activeSnapTransfer struct {
	term   uint64
	cancel context.CancelFunc
}

type proposeWaiter struct {
	term  uint64
	reply chan proposeReply
}

type proposeReply struct {
	index uint64
	term  uint64
	err   error
}

// Node is a single Raft consensus replica whose state is owned exclusively by
// one event-loop goroutine (§5.4).
type Node struct {
	cfg Config
	rng *rand.Rand

	// Event-loop owned state (never accessed from outside run()).
	role              Role
	currentTerm       uint64
	votedFor          string
	leaderID          string
	lastKnownLeader   string
	commitIndex       uint64
	lastApplied       uint64
	lastQueuedApply   uint64
	snapshotIndex     uint64
	snapshotTerm      uint64
	latestSnap        *snapshot.Snapshot
	entries           []wal.Entry
	baseMembers       []snapshot.Member
	members           []snapshot.Member
	pendingConfigIdx  uint64
	pendingSelfRemove uint64
	leadTransferee    string
	transferReply     chan transferReply
	preVotesGranted   map[string]bool
	votesGranted      map[string]bool
	lastLeaderContact time.Time
	electionStartAt   time.Time
	becameLeaderAt    time.Time
	lastPeerAck       map[string]time.Time
	appendErrStreak   map[string]int
	lastAppendWarn    map[string]time.Time
	lastSnapWarn      map[string]time.Time
	nextIndex         map[string]uint64
	matchIndex        map[string]uint64
	inflight          map[string]int
	keepaliveInflight map[string]bool
	snapInflight      map[string]activeSnapTransfer
	localSnapSaving   bool
	localSnapReply    chan error
	recvSnapSaving    bool
	recvSnapTerm      uint64
	recvSnapIdx       uint64
	recvSnapWaiters   []recvSnapWaiter
	pendingRecvSnap   *isInbound
	proposeWaiters    map[uint64]proposeWaiter
	noOpIndex         uint64
	readRound         uint64
	pendingReads      []*pendingRead
	maxSnapBytes      int // defaults to snapshot.MaxBodySize (512 MiB); overridden only in tests

	electionTimer  clock.Timer
	heartbeatTimer clock.Timer

	// Communication channels with external goroutines.
	inboundCh chan any
	rpcRespCh chan any
	appliedCh chan uint64
	ctx       context.Context
	cancel    context.CancelFunc
	stopCh    chan struct{}
	doneCh    chan struct{}
	rpcWg     sync.WaitGroup
	stopOnce  sync.Once
	startOnce sync.Once

	fatalMu    sync.RWMutex
	fatalErr   error
	failedStop bool

	// Async apply dispatcher (protects only its queue slice, never Raft state).
	applyMu     sync.Mutex
	applyQueue  []ApplyMsg
	applyNotify chan struct{}
	applyWg     sync.WaitGroup
}

type isHandleReply struct {
	resp *raftkvv1.InstallSnapshotResponse
	err  error
}

type recvSnapWaiter struct {
	reply chan isHandleReply
}

type localSnapSaveDoneMsg struct {
	snap  snapshot.Snapshot
	start time.Time
	err   error
}

type recvSnapSaveDoneMsg struct {
	reqTerm uint64
	snap    snapshot.Snapshot
	reply   chan isHandleReply
	err     error
}

type rvInbound struct {
	req   *raftkvv1.RequestVoteRequest
	reply chan *raftkvv1.RequestVoteResponse
}

type pvInbound struct {
	req   *raftkvv1.PreVoteRequest
	reply chan *raftkvv1.PreVoteResponse
}

type aeInbound struct {
	req   *raftkvv1.AppendEntriesRequest
	reply chan *raftkvv1.AppendEntriesResponse
}

type isInbound struct {
	req   *raftkvv1.InstallSnapshotRequest
	reply chan isHandleReply
}

type tnInbound struct {
	req   *raftkvv1.TimeoutNowRequest
	reply chan *raftkvv1.TimeoutNowResponse
}

type statusInbound struct {
	reply chan Status
}

type proposeInbound struct {
	kind  wal.EntryKind
	data  []byte
	ts    int64
	reply chan proposeReply
}

type snapInbound struct {
	index uint64
	body  []byte
	reply chan error
}

type readReply struct {
	index uint64
	err   error
}

type readInbound struct {
	reply chan readReply
}

type pendingRead struct {
	readIndex uint64
	round     uint64
	acks      map[string]bool
	replies   []chan readReply
}

type readProbeRespMsg struct {
	peerID  string
	reqTerm uint64
	round   uint64
	resp    *raftkvv1.AppendEntriesResponse
	err     error
}

type configChangeInbound struct {
	cc    ConfigChange
	reply chan proposeReply
}

type transferReply struct {
	leaderID string
	err      error
}

type transferInbound struct {
	targetID string
	reply    chan transferReply
}

type cancelTransferInbound struct{}

type tnRespMsg struct {
	peerID string
	err    error
}

type rvRespMsg struct {
	peerID  string
	reqTerm uint64
	resp    *raftkvv1.RequestVoteResponse
	err     error
}

type pvRespMsg struct {
	peerID  string
	reqTerm uint64
	resp    *raftkvv1.PreVoteResponse
	err     error
}

type aeRespMsg struct {
	peerID       string
	reqTerm      uint64
	prevLogIndex uint64
	lastSentIdx  uint64
	resp         *raftkvv1.AppendEntriesResponse
	err          error
}

type isRespMsg struct {
	peerID    string
	reqTerm   uint64
	snapIndex uint64
	resp      *raftkvv1.InstallSnapshotResponse
	err       error
}

type snapshotHeartbeatRespMsg struct {
	peerID  string
	reqTerm uint64
	resp    *raftkvv1.AppendEntriesResponse
	err     error
}

// NewNode constructs a Raft Node, restoring persistent state from cfg.Storage.
// Call Start() to launch the single-goroutine event loop.
func NewNode(cfg Config) (*Node, error) {
	if cfg.ID == "" {
		return nil, errors.New("raft: Config.ID is required")
	}
	if cfg.Clock == nil {
		return nil, errors.New("raft: Config.Clock is required")
	}
	if cfg.Transport == nil {
		return nil, errors.New("raft: Config.Transport is required")
	}
	if cfg.Storage == nil {
		return nil, errors.New("raft: Config.Storage is required")
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = defaultHeartbeatInterval
	}
	if cfg.ElectionTimeoutMin <= 0 {
		cfg.ElectionTimeoutMin = defaultElectionTimeoutMin
	}
	if cfg.ElectionTimeoutMax < cfg.ElectionTimeoutMin {
		cfg.ElectionTimeoutMax = max(defaultElectionTimeoutMax, cfg.ElectionTimeoutMin)
	}
	if cfg.RPCTimeout <= 0 {
		cfg.RPCTimeout = defaultRPCTimeout
	}
	if cfg.AppendTimeout <= 0 {
		cfg.AppendTimeout = defaultAppendTimeout
	}
	if cfg.MaxAppendEntries <= 0 {
		cfg.MaxAppendEntries = defaultMaxAppendEntries
	}
	if cfg.MaxAppendBytes <= 0 {
		cfg.MaxAppendBytes = defaultMaxAppendBytes
	}
	if cfg.MaxInflightAppends <= 0 {
		cfg.MaxInflightAppends = defaultMaxInflightAppends
	}
	if cfg.SnapshotThreshold == 0 {
		cfg.SnapshotThreshold = defaultSnapshotThreshold
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	recState, snap, hasSnap, err := cfg.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load storage: %w", err)
	}

	var rng *rand.Rand
	if cfg.Seed != 0 {
		u := uint64(cfg.Seed)                                //nolint:gosec // bit-exact seed conversion for deterministic PRNG
		rng = rand.New(rand.NewPCG(u, u^0x9e3779b97f4a7c15)) //nolint:gosec // deterministic Raft election jitter, not crypto
	} else {
		// Distinct per-node entropy when no explicit test seed is given so nodes
		// with Seed=0 do not draw identical election timeout sequences and split-vote.
		rng = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())) //nolint:gosec // Raft election jitter, not crypto
	}

	baseMembers := make([]snapshot.Member, len(cfg.Peers))
	copy(baseMembers, cfg.Peers)

	var snapIdx, snapTerm uint64
	var latestSnap *snapshot.Snapshot
	if hasSnap {
		snapIdx = snap.Header.Index
		snapTerm = snap.Header.Term
		cpSnap := snap
		cpSnap.Body = append([]byte(nil), snap.Body...)
		latestSnap = &cpSnap
		if len(snap.Header.Membership) > 0 {
			baseMembers = make([]snapshot.Member, len(snap.Header.Membership))
			copy(baseMembers, snap.Header.Membership)
		}
	}

	var entries []wal.Entry
	maxEntryTerm := snapTerm
	keepSuffix := true
	if hasSnap && snapIdx > 0 {
		for _, e := range recState.Entries {
			if e.Index == snapIdx && e.Term != snapTerm {
				keepSuffix = false
				break
			}
			if e.Index > snapIdx && e.Term < snapTerm {
				keepSuffix = false
				break
			}
		}
	}
	if keepSuffix {
		for _, e := range recState.Entries {
			if e.Index > snapIdx {
				entries = append(entries, e)
				if e.Term > maxEntryTerm {
					maxEntryTerm = e.Term
				}
			}
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:               cfg,
		rng:               rng,
		role:              RoleFollower,
		currentTerm:       max(recState.HardState.Term, maxEntryTerm),
		votedFor:          recState.HardState.VotedFor,
		commitIndex:       max(recState.HardState.CommitIndex, snapIdx),
		lastApplied:       snapIdx,
		lastQueuedApply:   snapIdx,
		snapshotIndex:     snapIdx,
		snapshotTerm:      snapTerm,
		latestSnap:        latestSnap,
		entries:           entries,
		baseMembers:       baseMembers,
		members:           cloneMembers(baseMembers),
		pendingReads:      nil,
		maxSnapBytes:      snapshot.MaxBodySize,
		preVotesGranted:   make(map[string]bool),
		votesGranted:      make(map[string]bool),
		lastPeerAck:       make(map[string]time.Time),
		appendErrStreak:   make(map[string]int),
		lastAppendWarn:    make(map[string]time.Time),
		lastSnapWarn:      make(map[string]time.Time),
		nextIndex:         make(map[string]uint64),
		matchIndex:        make(map[string]uint64),
		inflight:          make(map[string]int),
		keepaliveInflight: make(map[string]bool),
		snapInflight:      make(map[string]activeSnapTransfer),
		proposeWaiters:    make(map[uint64]proposeWaiter),
		inboundCh:         make(chan any, inboundQueueSize),
		rpcRespCh:         make(chan any, inboundQueueSize),
		appliedCh:         make(chan uint64, inboundQueueSize),
		applyNotify:       make(chan struct{}, 1),
		ctx:               ctx,
		cancel:            cancel,
		stopCh:            make(chan struct{}),
		doneCh:            make(chan struct{}),
	}

	n.rebuildMembership()
	n.electionTimer = cfg.Clock.NewTimer(n.randElectionTimeout())
	n.heartbeatTimer = cfg.Clock.NewTimer(cfg.HeartbeatInterval)
	n.heartbeatTimer.Stop()
	return n, nil
}

// Start launches the Raft event-loop and apply-dispatcher goroutines.
func (n *Node) Start() {
	n.startOnce.Do(func() {
		if n.cfg.ApplyCh != nil {
			n.applyWg.Add(1)
			go n.applyLoop()
		}
		go n.run()
	})
}

// Stop shuts down the event loop, cancels in-flight RPCs, and waits for all
// node goroutines to exit cleanly.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopCh)
		n.cancel()
		<-n.doneCh
		n.rpcWg.Wait()
		n.applyWg.Wait()
		n.electionTimer.Stop()
		n.heartbeatTimer.Stop()
	})
}

// Propose submits a client command to the Raft cluster and waits until it is
// committed (or until leadership is lost / ctx expires).
func (n *Node) Propose(ctx context.Context, kind wal.EntryKind, data []byte) (uint64, uint64, error) {
	reply := make(chan proposeReply, 1)
	cp := append([]byte(nil), data...)
	msg := proposeInbound{
		kind:  kind,
		data:  cp,
		ts:    n.cfg.Clock.Now().UnixNano(),
		reply: reply,
	}
	if err := n.enqueueInbound(ctx, msg); err != nil {
		return 0, 0, err
	}
	select {
	case res := <-reply:
		return res.index, res.term, res.err
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	case <-n.doneCh:
		return 0, 0, n.terminalErr()
	}
}

// FatalError returns the storage failure that terminated the node, if any.
func (n *Node) FatalError() error {
	n.fatalMu.RLock()
	defer n.fatalMu.RUnlock()
	return n.fatalErr
}

// Done returns a channel closed when the Raft event loop exits.
func (n *Node) Done() <-chan struct{} {
	return n.doneCh
}

func (n *Node) terminalErr() error {
	if err := n.FatalError(); err != nil {
		return err
	}
	return ErrNodeStopped
}

func (n *Node) failStop(err error) {
	if n.failedStop {
		return
	}
	wrapped := fmt.Errorf("%w: %w", ErrStorageFailure, err)
	n.fatalMu.Lock()
	n.fatalErr = wrapped
	n.fatalMu.Unlock()
	n.failedStop = true
	n.cfg.Logger.Error("raft: fatal storage failure, fail-stopping node",
		"node_id", n.cfg.ID,
		"term", n.currentTerm,
		"role", n.role.String(),
		"err", err,
	)
	n.failProposeWaiters(wrapped)
	n.failReadWaiters(wrapped)
	n.failTransferWaiter(wrapped)
	n.cancelAllSnapshots()
	n.cancel()
}

// Status returns a consistent snapshot of the node's current Raft state.
func (n *Node) Status(ctx context.Context) (Status, error) {
	reply := make(chan Status, 1)
	if err := n.enqueueInbound(ctx, statusInbound{reply: reply}); err != nil {
		return Status{}, err
	}
	select {
	case st := <-reply:
		return st, nil
	case <-ctx.Done():
		return Status{}, ctx.Err()
	case <-n.doneCh:
		return Status{}, n.terminalErr()
	}
}

// Snapshot compacts all log entries up to index into a durable snapshot and
// deletes covered WAL segments (§7).
func (n *Node) Snapshot(ctx context.Context, index uint64, body []byte) error {
	reply := make(chan error, 1)
	cp := append([]byte(nil), body...)
	if err := n.enqueueInbound(ctx, snapInbound{index: index, body: cp, reply: reply}); err != nil {
		return err
	}
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.doneCh:
		return n.terminalErr()
	}
}

// ReadIndex confirms leadership via a quorum heartbeat round and returns a
// linearizable read index once committed and applied through that index
// (Dissertation §6.4).
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	reply := make(chan readReply, 1)
	if err := n.enqueueInbound(ctx, readInbound{reply: reply}); err != nil {
		return 0, err
	}
	select {
	case res := <-reply:
		return res.index, res.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.doneCh:
		return 0, n.terminalErr()
	}
}

// ProposeConfigChange proposes a single-server membership change (Dissertation §4.1)
// and blocks until it is committed or fails.
func (n *Node) ProposeConfigChange(ctx context.Context, cc ConfigChange) error {
	reply := make(chan proposeReply, 1)
	if err := n.enqueueInbound(ctx, configChangeInbound{cc: cc, reply: reply}); err != nil {
		return err
	}
	select {
	case res := <-reply:
		return res.err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.doneCh:
		return n.terminalErr()
	}
}

// AddNode joins a new server to the cluster cleanly. When asLearner is false, the
// server is added as a non-voting learner, caught up with leader replication, and
// promoted to voter in a second single-server config change (§4.1).
func (n *Node) AddNode(ctx context.Context, nodeID, raftAddr string, asLearner bool) ([]snapshot.Member, error) {
	for {
		err := n.ProposeConfigChange(ctx, ConfigChange{
			Op:       ConfigAddLearner,
			NodeID:   nodeID,
			RaftAddr: raftAddr,
		})
		if err == nil {
			break
		}
		if !errors.Is(err, ErrNoCurrentTermCommit) && !errors.Is(err, ErrConfigChangePending) {
			return nil, err
		}
		select {
		case <-time.After(15 * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if asLearner {
		st, err := n.Status(ctx)
		if err != nil {
			return nil, err
		}
		return st.Members, nil
	}

	// Wait until learner catches up close to leader's log before promoting to voter.
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for {
		st, err := n.Status(ctx)
		if err != nil {
			return nil, err
		}
		if st.Role != RoleLeader {
			return nil, ErrNotLeader
		}
		matched := st.MatchIndex[nodeID]
		if matched >= st.CommitIndex && st.LastLogIndex-matched <= 5 {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	for {
		err := n.ProposeConfigChange(ctx, ConfigChange{
			Op:     ConfigPromoteLearner,
			NodeID: nodeID,
		})
		if err == nil {
			break
		}
		if !errors.Is(err, ErrNoCurrentTermCommit) && !errors.Is(err, ErrConfigChangePending) {
			return nil, err
		}
		select {
		case <-time.After(15 * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	st, err := n.Status(ctx)
	if err != nil {
		return nil, err
	}
	return st.Members, nil
}

// RemoveNode removes nodeID from cluster membership via a single-server
// membership transition (Dissertation §4.1).
func (n *Node) RemoveNode(ctx context.Context, nodeID string) ([]snapshot.Member, error) {
	for {
		err := n.ProposeConfigChange(ctx, ConfigChange{
			Op:     ConfigRemoveNode,
			NodeID: nodeID,
		})
		if err == nil {
			break
		}
		if !errors.Is(err, ErrNoCurrentTermCommit) && !errors.Is(err, ErrConfigChangePending) {
			return nil, err
		}
		select {
		case <-time.After(15 * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	st, err := n.Status(ctx)
	if err != nil {
		return nil, err
	}
	return st.Members, nil
}

// TransferLeadership transfers Raft leadership gracefully to targetID (or the
// most caught-up voting follower when targetID is empty) using TimeoutNow (§3.10).
func (n *Node) TransferLeadership(ctx context.Context, targetID string) (string, error) {
	reply := make(chan transferReply, 1)
	if err := n.enqueueInbound(ctx, transferInbound{targetID: targetID, reply: reply}); err != nil {
		return "", err
	}
	select {
	case res := <-reply:
		return res.leaderID, res.err
	case <-ctx.Done():
		cancelCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		if err := n.enqueueInbound(cancelCtx, cancelTransferInbound{}); err != nil {
			cancel()
			return "", ctx.Err()
		}
		cancel()
		return "", ctx.Err()
	case <-n.doneCh:
		return "", n.terminalErr()
	}
}

// HandleRequestVote implements transport.Handler.
func (n *Node) HandleRequestVote(ctx context.Context, req *raftkvv1.RequestVoteRequest) (*raftkvv1.RequestVoteResponse, error) {
	reply := make(chan *raftkvv1.RequestVoteResponse, 1)
	if err := n.enqueueInbound(ctx, rvInbound{req: req, reply: reply}); err != nil {
		return nil, err
	}
	select {
	case resp := <-reply:
		return resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.doneCh:
		return nil, n.terminalErr()
	}
}

// HandlePreVote implements transport.Handler.
func (n *Node) HandlePreVote(ctx context.Context, req *raftkvv1.PreVoteRequest) (*raftkvv1.PreVoteResponse, error) {
	reply := make(chan *raftkvv1.PreVoteResponse, 1)
	if err := n.enqueueInbound(ctx, pvInbound{req: req, reply: reply}); err != nil {
		return nil, err
	}
	select {
	case resp := <-reply:
		return resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.doneCh:
		return nil, n.terminalErr()
	}
}

// HandleAppendEntries implements transport.Handler.
func (n *Node) HandleAppendEntries(ctx context.Context, req *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error) {
	reply := make(chan *raftkvv1.AppendEntriesResponse, 1)
	if err := n.enqueueInbound(ctx, aeInbound{req: req, reply: reply}); err != nil {
		return nil, err
	}
	select {
	case resp := <-reply:
		return resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.doneCh:
		return nil, n.terminalErr()
	}
}

// HandleInstallSnapshot implements transport.Handler (§7 / Fig. 13).
func (n *Node) HandleInstallSnapshot(ctx context.Context, req *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error) {
	reply := make(chan isHandleReply, 1)
	if err := n.enqueueInbound(ctx, isInbound{req: req, reply: reply}); err != nil {
		return nil, err
	}
	select {
	case res := <-reply:
		return res.resp, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.doneCh:
		return nil, n.terminalErr()
	}
}

// HandleTimeoutNow implements transport.Handler (Dissertation §3.10).
func (n *Node) HandleTimeoutNow(ctx context.Context, req *raftkvv1.TimeoutNowRequest) (*raftkvv1.TimeoutNowResponse, error) {
	reply := make(chan *raftkvv1.TimeoutNowResponse, 1)
	if err := n.enqueueInbound(ctx, tnInbound{req: req, reply: reply}); err != nil {
		return nil, err
	}
	select {
	case resp := <-reply:
		return resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.doneCh:
		return nil, n.terminalErr()
	}
}

func (n *Node) enqueueInbound(ctx context.Context, msg any) error {
	select {
	case <-n.stopCh:
		return n.terminalErr()
	case <-n.doneCh:
		return n.terminalErr()
	default:
	}
	select {
	case n.inboundCh <- msg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopCh:
		return n.terminalErr()
	case <-n.doneCh:
		return n.terminalErr()
	}
}

func (n *Node) run() {
	defer close(n.doneCh)

	// Enqueue any committed WAL entries recovered at startup.
	n.advanceApply()

	for {
		select {
		case <-n.stopCh:
			n.persistHardState()
			n.failProposeWaiters(ErrNodeStopped)
			n.failReadWaiters(ErrNodeStopped)
			n.failTransferWaiter(ErrNodeStopped)
			n.cancelAllSnapshots()
			return
		case msg := <-n.inboundCh:
			n.dispatchInbound(msg)
		case msg := <-n.rpcRespCh:
			n.handleRPCResp(msg)
		case idx := <-n.appliedCh:
			if idx > n.lastApplied {
				n.lastApplied = idx
				n.advanceReads()
			}
		case <-n.electionTimer.C():
			n.onElectionTimeout()
		case <-n.heartbeatTimer.C():
			n.onHeartbeatTimeout()
		}
		if n.failedStop {
			return
		}
	}
}

func (n *Node) applyLoop() {
	defer n.applyWg.Done()

	for {
		n.applyMu.Lock()
		batch := n.applyQueue
		n.applyQueue = nil
		n.applyMu.Unlock()

		for _, msg := range batch {
			select {
			case n.cfg.ApplyCh <- msg:
			case <-n.stopCh:
				return
			case <-n.doneCh:
				return
			}
			appliedIdx := msg.CommandIndex
			if msg.SnapshotValid {
				appliedIdx = msg.Snapshot.Header.Index
			}
			select {
			case n.appliedCh <- appliedIdx:
			case <-n.stopCh:
				return
			case <-n.doneCh:
				return
			}
		}

		select {
		case <-n.applyNotify:
		case <-n.stopCh:
			return
		case <-n.doneCh:
			return
		}
	}
}

func (n *Node) dispatchInbound(first any) {
	switch p := first.(type) {
	case proposeInbound:
		batch := make([]proposeInbound, 1, 16)
		batch[0] = p
		var trailing any
		for len(batch) < n.cfg.MaxAppendEntries {
			select {
			case next := <-n.inboundCh:
				if p2, ok := next.(proposeInbound); ok {
					batch = append(batch, p2)
				} else {
					trailing = next
				}
			default:
				n.handleProposeBatch(batch)
				return
			}
			if trailing != nil {
				break
			}
		}
		n.handleProposeBatch(batch)
		if trailing != nil {
			n.dispatchInbound(trailing)
		}
	case readInbound:
		reads := make([]readInbound, 1, 16)
		reads[0] = p
		var trailing any
		for len(reads) < 256 {
			select {
			case next := <-n.inboundCh:
				if r2, ok := next.(readInbound); ok {
					reads = append(reads, r2)
				} else {
					trailing = next
				}
			default:
				n.handleReadIndexBatch(reads)
				return
			}
			if trailing != nil {
				break
			}
		}
		n.handleReadIndexBatch(reads)
		if trailing != nil {
			n.dispatchInbound(trailing)
		}
	default:
		n.handleInbound(first)
	}
}

func (n *Node) handleInbound(msg any) {
	switch m := msg.(type) {
	case rvInbound:
		if resp := n.handleRequestVote(m.req); resp != nil {
			m.reply <- resp
		}
	case pvInbound:
		m.reply <- n.handlePreVote(m.req)
	case aeInbound:
		if resp := n.handleAppendEntries(m.req); resp != nil {
			m.reply <- resp
		}
	case isInbound:
		n.handleInstallSnapshot(m)
	case snapInbound:
		n.handleLocalSnapshot(m)
	case readInbound:
		n.handleReadIndex(m)
	case configChangeInbound:
		n.handleConfigChange(m)
	case transferInbound:
		n.handleTransferLeadership(m)
	case cancelTransferInbound:
		n.leadTransferee = ""
		n.transferReply = nil
	case tnInbound:
		m.reply <- n.handleTimeoutNow(m.req)
	case proposeInbound:
		n.handlePropose(m)
	case statusInbound:
		members := make([]snapshot.Member, len(n.members))
		copy(members, n.members)
		matches := make(map[string]uint64, len(n.matchIndex))
		for k, v := range n.matchIndex {
			matches[k] = v
		}
		lastIdx, lastTerm := n.lastLogIndexAndTerm()
		m.reply <- Status{
			ID:            n.cfg.ID,
			Role:          n.role,
			Term:          n.currentTerm,
			VotedFor:      n.votedFor,
			LeaderID:      n.leaderID,
			CommitIndex:   n.commitIndex,
			LastApplied:   n.lastApplied,
			LastLogIndex:  lastIdx,
			LastLogTerm:   lastTerm,
			SnapshotIndex: n.snapshotIndex,
			Members:       members,
			MatchIndex:    matches,
		}
	}
}

func (n *Node) handleRPCResp(msg any) {
	switch m := msg.(type) {
	case rvRespMsg:
		if m.err != nil {
			return
		}
		n.handleRequestVoteResp(m.peerID, m.reqTerm, m.resp)
	case pvRespMsg:
		if m.err != nil {
			return
		}
		n.handlePreVoteResp(m.peerID, m.reqTerm, m.resp)
	case aeRespMsg:
		n.handleAppendEntriesResp(m)
	case isRespMsg:
		n.handleInstallSnapshotResp(m)
	case readProbeRespMsg:
		n.handleReadProbeResp(m)
	case snapshotHeartbeatRespMsg:
		n.handleSnapshotHeartbeatResp(m)
	case localSnapSaveDoneMsg:
		n.handleLocalSnapSaveDone(m)
	case recvSnapSaveDoneMsg:
		n.handleRecvSnapSaveDone(m)
	case tnRespMsg:
		if m.err != nil && n.leadTransferee == m.peerID {
			n.failTransferWaiter(m.err)
		}
	}
}

func (n *Node) onElectionTimeout() {
	switch n.role {
	case RoleFollower, RolePreCandidate:
		// Dissertation §9.6: run PreVote before incrementing currentTerm.
		n.startPreVote()
	case RoleCandidate:
		// Fig. 2 Candidates (§5.2): if election timeout elapses, start new election.
		n.startElection()
	case RoleLeader:
		// Leaders use heartbeatTimer for heartbeats and CheckQuorum; ignore stale ticks.
	}
}

func (n *Node) onHeartbeatTimeout() {
	// Drain already-buffered peer responses before evaluating CheckQuorum so
	// Go's random select order cannot ignore just-received acks.
drain:
	for {
		select {
		case <-n.stopCh:
			return
		case msg := <-n.rpcRespCh:
			n.handleRPCResp(msg)
			if n.failedStop {
				return
			}
		default:
			break drain
		}
	}
	if n.role != RoleLeader {
		return
	}
	// CheckQuorum (Dissertation §4.2.3): leader steps down if it hasn't heard from
	// a majority of voters within an election timeout.
	if !n.hasActiveQuorum() {
		n.cfg.Logger.Warn("raft: leader lost quorum, stepping down",
			"node_id", n.cfg.ID,
			"term", n.currentTerm,
			"role", n.role.String(),
			"since_leader_ms", n.cfg.Clock.Since(n.becameLeaderAt).Milliseconds(),
			"peer_ack_ms", n.peerAckSummary(),
		)
		n.stepDown(n.currentTerm)
		return
	}
	n.heartbeatTimer.Reset(n.cfg.HeartbeatInterval)
	n.replicateToAll(true)
	if len(n.pendingReads) > 0 {
		n.sendReadProbes(n.readRound)
	}
}

func (n *Node) startPreVote() {
	if !n.isVoter(n.cfg.ID) {
		n.resetElectionTimer()
		return
	}

	n.role = RolePreCandidate
	n.leaderID = ""
	clear(n.preVotesGranted)
	n.preVotesGranted[n.cfg.ID] = true
	n.resetElectionTimer()

	// Dissertation §9.6: PreVote uses hypothetical nextTerm = currentTerm + 1
	// WITHOUT modifying currentTerm, votedFor, or persisting to WAL.
	nextTerm := n.currentTerm + 1
	lastIdx, lastTerm := n.lastLogIndexAndTerm()

	if len(n.preVotesGranted) >= n.quorum() {
		n.startElection()
		return
	}

	for _, peer := range n.votingPeers() {
		req := &raftkvv1.PreVoteRequest{
			Term:         nextTerm,
			CandidateId:  n.cfg.ID,
			LastLogIndex: lastIdx,
			LastLogTerm:  lastTerm,
		}
		n.sendPreVoteAsync(peer.ID, nextTerm, req)
	}
}

func (n *Node) startElection() {
	if !n.isVoter(n.cfg.ID) {
		n.resetElectionTimer()
		return
	}

	// Fig. 2 Candidates (§5.2): increment currentTerm, vote for self, reset timer,
	// persist state BEFORE sending RequestVote RPCs.
	n.role = RoleCandidate
	n.currentTerm++
	n.votedFor = n.cfg.ID
	n.leaderID = ""
	n.electionStartAt = n.cfg.Clock.Now()
	if n.cfg.OnElection != nil {
		n.cfg.OnElection()
	}
	clear(n.votesGranted)
	n.votesGranted[n.cfg.ID] = true
	if !n.persistHardState() {
		return
	}
	n.resetElectionTimer()

	if len(n.votesGranted) >= n.quorum() {
		n.becomeLeader()
		return
	}

	term := n.currentTerm
	lastIdx, lastTerm := n.lastLogIndexAndTerm()
	for _, peer := range n.votingPeers() {
		req := &raftkvv1.RequestVoteRequest{
			Term:         term,
			CandidateId:  n.cfg.ID,
			LastLogIndex: lastIdx,
			LastLogTerm:  lastTerm,
		}
		n.sendRequestVoteAsync(peer.ID, term, req)
	}
}

func (n *Node) becomeLeader() {
	// Fig. 2 Leaders + Raft §5.4.2 / §8: transition to leader, initialize
	// nextIndex/matchIndex, append a no-op entry in currentTerm, and replicate.
	n.role = RoleLeader
	n.setLeader(n.cfg.ID)
	now := n.cfg.Clock.Now()
	n.becameLeaderAt = now
	if !n.electionStartAt.IsZero() && n.cfg.OnElectionDuration != nil {
		n.cfg.OnElectionDuration(now.Sub(n.electionStartAt))
		n.electionStartAt = time.Time{}
	}
	clear(n.lastPeerAck)
	n.lastPeerAck[n.cfg.ID] = now
	for peerID, granted := range n.votesGranted {
		if granted {
			n.lastPeerAck[peerID] = now
		}
	}

	lastIdx, _ := n.lastLogIndexAndTerm()
	noop := wal.Entry{
		Index:             lastIdx + 1,
		Term:              n.currentTerm,
		Kind:              wal.EntryNoOp,
		TimestampUnixNano: now.UnixNano(),
	}
	if err := n.appendLocalEntries([]wal.Entry{noop}); err != nil {
		n.failStop(err)
		return
	}

	newLastIdx, _ := n.lastLogIndexAndTerm()
	clear(n.nextIndex)
	clear(n.matchIndex)
	clear(n.inflight)
	clear(n.keepaliveInflight)
	n.cancelAllSnapshots()
	clear(n.appendErrStreak)
	clear(n.lastAppendWarn)
	clear(n.lastSnapWarn)
	for _, m := range n.members {
		if m.ID == n.cfg.ID {
			continue
		}
		// Start nextIndex at pre-noop index + 1 (i.e. lastIdx + 1) so peers receive the no-op.
		n.nextIndex[m.ID] = lastIdx + 1
		n.matchIndex[m.ID] = 0
		n.inflight[m.ID] = 0
	}
	_ = newLastIdx

	n.electionTimer.Stop()
	n.heartbeatTimer.Reset(n.cfg.HeartbeatInterval)
	n.noOpIndex = noop.Index
	n.advanceCommitIndex()
	n.replicateToAll(true)
}

func (n *Node) stepDown(newTerm uint64) {
	changed := false
	if newTerm > n.currentTerm {
		// Fig. 2 All Servers rule: if RPC request or response contains term T > currentTerm,
		// set currentTerm = T, convert to follower, and clear votedFor.
		n.currentTerm = newTerm
		n.votedFor = ""
		changed = true
	}
	if n.role == RoleLeader {
		n.failProposeWaiters(ErrLeadershipLost)
		n.failReadWaiters(ErrLeadershipLost)
	}
	n.noOpIndex = 0
	n.leadTransferee = ""
	n.role = RoleFollower
	n.leaderID = ""
	clear(n.preVotesGranted)
	clear(n.votesGranted)
	clear(n.inflight)
	clear(n.keepaliveInflight)
	n.cancelAllSnapshots()
	n.heartbeatTimer.Stop()
	n.resetElectionTimer()
	if changed {
		if !n.persistHardState() {
			return
		}
	}
}

func (n *Node) handleProposeBatch(batch []proposeInbound) {
	if n.role != RoleLeader {
		for _, m := range batch {
			m.reply <- proposeReply{err: ErrNotLeader}
		}
		return
	}
	if n.leadTransferee != "" {
		for _, m := range batch {
			m.reply <- proposeReply{err: ErrTransferringLeadership}
		}
		return
	}
	lastIdx, _ := n.lastLogIndexAndTerm()
	term := n.currentTerm
	entries := make([]wal.Entry, len(batch))
	for i, m := range batch {
		entries[i] = wal.Entry{
			Index:             lastIdx + 1 + uint64(i), //nolint:gosec // i >= 0
			Term:              term,
			Kind:              m.kind,
			TimestampUnixNano: m.ts,
			Data:              m.data,
		}
	}
	if err := n.appendLocalEntries(entries); err != nil {
		n.failStop(err)
		for _, m := range batch {
			m.reply <- proposeReply{err: n.terminalErr()}
		}
		return
	}
	for i, m := range batch {
		n.proposeWaiters[entries[i].Index] = proposeWaiter{term: term, reply: m.reply}
	}
	n.advanceCommitIndex()
	n.replicateToAll(false)
}

func (n *Node) handlePropose(m proposeInbound) {
	n.handleProposeBatch([]proposeInbound{m})
}

func (n *Node) handlePreVote(req *raftkvv1.PreVoteRequest) *raftkvv1.PreVoteResponse {
	// Dissertation §9.6: PreVote never updates currentTerm or votedFor.
	// Reject if we currently have an active leader or heard from one within ElectionTimeoutMin.
	withinLeaderTimeout := n.role == RoleLeader ||
		(!n.lastLeaderContact.IsZero() && n.cfg.Clock.Since(n.lastLeaderContact) < n.cfg.ElectionTimeoutMin)
	if withinLeaderTimeout {
		return &raftkvv1.PreVoteResponse{Term: n.currentTerm, VoteGranted: false}
	}

	if req.GetTerm() <= n.currentTerm {
		return &raftkvv1.PreVoteResponse{Term: n.currentTerm, VoteGranted: false}
	}
	if !n.isLogUpToDate(req.GetLastLogIndex(), req.GetLastLogTerm()) {
		return &raftkvv1.PreVoteResponse{Term: n.currentTerm, VoteGranted: false}
	}
	return &raftkvv1.PreVoteResponse{Term: n.currentTerm, VoteGranted: true}
}

func (n *Node) handlePreVoteResp(peerID string, reqTerm uint64, resp *raftkvv1.PreVoteResponse) {
	if resp.GetTerm() > n.currentTerm {
		n.stepDown(resp.GetTerm())
		return
	}
	if n.role != RolePreCandidate || reqTerm != n.currentTerm+1 {
		return
	}
	if !resp.GetVoteGranted() || !n.isVoter(peerID) {
		return
	}
	n.preVotesGranted[peerID] = true
	if len(n.preVotesGranted) >= n.quorum() {
		n.startElection()
	}
}

func (n *Node) handleRequestVote(req *raftkvv1.RequestVoteRequest) *raftkvv1.RequestVoteResponse {
	// Fig. 2 All Servers rule: step down on higher term.
	if req.GetTerm() > n.currentTerm {
		n.stepDown(req.GetTerm())
		if n.failedStop {
			return nil
		}
	}

	// Fig. 2 RequestVote rule 1: reply false if term < currentTerm.
	if req.GetTerm() < n.currentTerm {
		return &raftkvv1.RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}
	}

	// Fig. 2 RequestVote rule 2 & Raft §5.4.1 election restriction.
	canVote := n.votedFor == "" || n.votedFor == req.GetCandidateId()
	if canVote && n.isLogUpToDate(req.GetLastLogIndex(), req.GetLastLogTerm()) {
		n.votedFor = req.GetCandidateId()
		n.leaderID = ""
		// Fig. 2 persistent state: persist votedFor BEFORE replying to RPC.
		if !n.persistHardState() {
			return nil
		}
		n.resetElectionTimer()
		return &raftkvv1.RequestVoteResponse{Term: n.currentTerm, VoteGranted: true}
	}
	return &raftkvv1.RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}
}

func (n *Node) handleRequestVoteResp(peerID string, reqTerm uint64, resp *raftkvv1.RequestVoteResponse) {
	// Fig. 2 All Servers rule.
	if resp.GetTerm() > n.currentTerm {
		n.stepDown(resp.GetTerm())
		return
	}
	if n.role != RoleCandidate || reqTerm != n.currentTerm {
		return
	}
	if !resp.GetVoteGranted() || !n.isVoter(peerID) {
		return
	}
	n.votesGranted[peerID] = true
	if len(n.votesGranted) >= n.quorum() {
		n.becomeLeader()
	}
}

func (n *Node) handleAppendEntries(req *raftkvv1.AppendEntriesRequest) *raftkvv1.AppendEntriesResponse {
	// Fig. 2 All Servers rule.
	if req.GetTerm() > n.currentTerm {
		n.stepDown(req.GetTerm())
		if n.failedStop {
			return nil
		}
	}

	// Fig. 2 AppendEntries rule 1: reply false if term < currentTerm.
	if req.GetTerm() < n.currentTerm {
		return &raftkvv1.AppendEntriesResponse{Term: n.currentTerm, Success: false}
	}

	// Fig. 2 Candidates/PreCandidates rule: recognize valid leader for currentTerm.
	if n.role != RoleFollower {
		n.role = RoleFollower
		clear(n.preVotesGranted)
		clear(n.votesGranted)
		clear(n.inflight)
		n.heartbeatTimer.Stop()
	}
	n.setLeader(req.GetLeaderId())
	n.resolveTransferWaiter(n.leaderID)
	n.lastLeaderContact = n.cfg.Clock.Now()
	n.resetElectionTimer()

	prevIdx := req.GetPrevLogIndex()
	prevTerm := req.GetPrevLogTerm()
	lastIdx, _ := n.lastLogIndexAndTerm()

	// Fig. 2 AppendEntries rule 2 + Fast Backtracking (§5.3):
	// Reply false if log does not contain an entry at prevLogIndex whose term matches prevLogTerm.
	if prevIdx > lastIdx {
		return &raftkvv1.AppendEntriesResponse{
			Term:          n.currentTerm,
			Success:       false,
			ConflictIndex: lastIdx + 1,
			ConflictTerm:  0,
		}
	}
	if prevIdx < n.snapshotIndex {
		return &raftkvv1.AppendEntriesResponse{
			Term:          n.currentTerm,
			Success:       false,
			ConflictIndex: n.snapshotIndex + 1,
			ConflictTerm:  0,
		}
	}
	if prevIdx > 0 {
		localTerm, ok := n.termAt(prevIdx)
		if !ok || localTerm != prevTerm {
			conflictIdx := prevIdx
			for conflictIdx > n.snapshotIndex+1 {
				t, exists := n.termAt(conflictIdx - 1)
				if !exists || t != localTerm {
					break
				}
				conflictIdx--
			}
			return &raftkvv1.AppendEntriesResponse{
				Term:          n.currentTerm,
				Success:       false,
				ConflictIndex: conflictIdx,
				ConflictTerm:  localTerm,
			}
		}
	}

	// Fig. 2 AppendEntries rules 3 & 4: check for conflicts and append new entries.
	protoEntries := req.GetEntries()
	for i, pe := range protoEntries {
		e := entryFromProto(pe)
		curLast, _ := n.lastLogIndexAndTerm()
		if e.Index <= curLast {
			existingTerm, ok := n.termAt(e.Index)
			if ok && existingTerm == e.Term {
				continue
			}
			// Fig. 2 AppendEntries rule 3: delete conflicting entry and all that follow it.
			if err := n.truncateLocalAfter(e.Index - 1); err != nil {
				n.failStop(err)
				return nil
			}
		}
		// Fig. 2 AppendEntries rule 4: append any new entries not already in the log.
		toAppend := make([]wal.Entry, 0, len(protoEntries)-i)
		for j := i; j < len(protoEntries); j++ {
			toAppend = append(toAppend, entryFromProto(protoEntries[j]))
		}
		if err := n.appendLocalEntries(toAppend); err != nil {
			n.failStop(err)
			return nil
		}
		break
	}

	// Fig. 2 AppendEntries rule 5: advance commitIndex up to min(leaderCommit, index of last new entry).
	// Note: when len(protoEntries)==0 (heartbeat), prevIdx is the highest index verified to match leader.
	verifiedIdx := prevIdx + uint64(len(protoEntries))
	if req.GetLeaderCommit() > n.commitIndex {
		newCommit := min(req.GetLeaderCommit(), verifiedIdx)
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.advanceApply()
		}
	}

	return &raftkvv1.AppendEntriesResponse{
		Term:       n.currentTerm,
		Success:    true,
		MatchIndex: verifiedIdx,
	}
}

func (n *Node) handleAppendEntriesResp(m aeRespMsg) {
	if m.err != nil {
		if n.cfg.OnAppendEntriesFailure != nil {
			if errors.Is(m.err, context.DeadlineExceeded) {
				n.cfg.OnAppendEntriesFailure("timeout")
			} else {
				n.cfg.OnAppendEntriesFailure("transport")
			}
		}
		if n.role == RoleLeader && m.reqTerm == n.currentTerm {
			if n.inflight[m.peerID] > 0 {
				n.inflight[m.peerID]--
			}
			n.appendErrStreak[m.peerID]++
			// Roll back optimistic nextIndex on dropped/timed-out batch so it is retried.
			// When an unconfirmed probe at prevLogIndex > matchIndex fails repeatedly
			// (e.g., throttled link timing out on prevLogIndex==snapshotIndex), step back
			// below prevLogIndex so a compacted leader falls back to InstallSnapshot.
			floor := max(m.prevLogIndex+1, n.matchIndex[m.peerID]+1)
			if m.prevLogIndex > n.matchIndex[m.peerID] && n.appendErrStreak[m.peerID] >= 2 {
				floor = max(m.prevLogIndex, n.matchIndex[m.peerID]+1)
			}
			if cur := n.nextIndex[m.peerID]; cur > floor {
				n.nextIndex[m.peerID] = floor
			}
			if n.appendErrStreak[m.peerID] >= 2 {
				now := n.cfg.Clock.Now()
				lastWarn, hasWarned := n.lastAppendWarn[m.peerID]
				if !hasWarned || now.Sub(lastWarn) >= appendErrWarnInterval {
					n.lastAppendWarn[m.peerID] = now
					n.cfg.Logger.Warn("raft: peer AppendEntries failing repeatedly",
						"node_id", n.cfg.ID,
						"term", n.currentTerm,
						"role", n.role.String(),
						"peer", m.peerID,
						"next_index", n.nextIndex[m.peerID],
						"prev_log_index", m.prevLogIndex,
						"failures", n.appendErrStreak[m.peerID],
						"err", m.err,
					)
				}
			}
		}
		return
	}

	resp := m.resp
	// Fig. 2 All Servers rule.
	if resp.GetTerm() > n.currentTerm {
		n.stepDown(resp.GetTerm())
		return
	}
	if n.role != RoleLeader || m.reqTerm != n.currentTerm {
		return
	}
	if n.inflight[m.peerID] > 0 {
		n.inflight[m.peerID]--
	}
	n.appendErrStreak[m.peerID] = 0
	n.lastPeerAck[m.peerID] = n.cfg.Clock.Now()

	if resp.GetSuccess() {
		if resp.GetMatchIndex() > n.matchIndex[m.peerID] {
			n.matchIndex[m.peerID] = resp.GetMatchIndex()
		}
		if n.nextIndex[m.peerID] <= n.matchIndex[m.peerID] {
			n.nextIndex[m.peerID] = n.matchIndex[m.peerID] + 1
		}
		n.advanceCommitIndex()
		if n.leadTransferee == m.peerID {
			lastIdx, _ := n.lastLogIndexAndTerm()
			if n.matchIndex[m.peerID] >= lastIdx {
				n.sendTimeoutNowAsync(m.peerID, n.currentTerm)
				return
			}
		}
		n.replicateToPeer(m.peerID, false)
		return
	}

	// Ignore stale out-of-order rejection behind already-confirmed matchIndex.
	if m.prevLogIndex < n.matchIndex[m.peerID] {
		return
	}
	if n.cfg.OnAppendEntriesFailure != nil {
		n.cfg.OnAppendEntriesFailure("rejected")
	}

	// Fast backtracking (§5.3 / Dissertation): jump across an entire conflicting term in one RTT.
	var nextIdx uint64
	if resp.GetConflictTerm() == 0 {
		nextIdx = max(1, resp.GetConflictIndex())
	} else {
		if lastIdxOfTerm, ok := n.lastIndexOfTerm(resp.GetConflictTerm()); ok {
			nextIdx = lastIdxOfTerm + 1
		} else {
			nextIdx = max(1, resp.GetConflictIndex())
		}
	}
	minNext := n.matchIndex[m.peerID] + 1
	if nextIdx < minNext {
		nextIdx = minNext
	}
	n.nextIndex[m.peerID] = nextIdx
	n.replicateToPeer(m.peerID, false)
}

func (n *Node) replicateToAll(sendHeartbeat bool) {
	for _, m := range n.members {
		if m.ID == n.cfg.ID {
			continue
		}
		n.replicateToPeer(m.ID, sendHeartbeat)
	}
}

func (n *Node) replicateToPeer(peerID string, sendHeartbeat bool) {
	if n.role != RoleLeader {
		return
	}
	lastIdx, _ := n.lastLogIndexAndTerm()

	for n.inflight[peerID] < n.cfg.MaxInflightAppends {
		nextIdx := n.nextIndex[peerID]
		if nextIdx == 0 {
			nextIdx = 1
		}

		// Trigger InstallSnapshot when follower lags behind compacted log prefix (§7).
		if nextIdx <= n.snapshotIndex {
			n.maybeSendSnapshot(peerID)
			// Keep sending lightweight heartbeats during long snapshot transfers so
			// follower election timers and leader CheckQuorum acks stay alive.
			if sendHeartbeat {
				n.sendSnapshotHeartbeatAsync(peerID, n.currentTerm)
			}
			return
		}

		prevIdx := nextIdx - 1
		prevTerm, ok := n.termAt(prevIdx)
		if !ok {
			return
		}

		if nextIdx > lastIdx {
			// When an entry batch or probe is already in-flight on this peer stream,
			// send at most one lightweight keepalive heartbeat instead of piling up
			// redundant state-mutating AppendEntries probes behind multi-MB payloads.
			if sendHeartbeat {
				if n.inflight[peerID] > 0 {
					n.sendSnapshotHeartbeatAsync(peerID, n.currentTerm)
					return
				}
				req := &raftkvv1.AppendEntriesRequest{
					Term:         n.currentTerm,
					LeaderId:     n.cfg.ID,
					PrevLogIndex: prevIdx,
					PrevLogTerm:  prevTerm,
					LeaderCommit: n.commitIndex,
				}
				n.inflight[peerID]++
				n.sendAppendEntriesAsync(peerID, n.currentTerm, prevIdx, prevIdx, req)
			}
			return
		}

		batch, endIdx := n.buildAppendBatch(nextIdx, lastIdx)
		if len(batch) == 0 {
			return
		}

		req := &raftkvv1.AppendEntriesRequest{
			Term:         n.currentTerm,
			LeaderId:     n.cfg.ID,
			PrevLogIndex: prevIdx,
			PrevLogTerm:  prevTerm,
			Entries:      batch,
			LeaderCommit: n.commitIndex,
		}
		n.nextIndex[peerID] = endIdx + 1
		n.inflight[peerID]++
		n.sendAppendEntriesAsync(peerID, n.currentTerm, prevIdx, endIdx, req)
		sendHeartbeat = false

		// Do not pipeline further batches until follower confirms prevIdx matches matchIndex.
		if prevIdx > n.matchIndex[peerID] {
			return
		}
	}
	if sendHeartbeat {
		n.sendSnapshotHeartbeatAsync(peerID, n.currentTerm)
	}
}

// buildAppendBatch packs entries starting at nextIdx bounded by both MaxAppendEntries
// and MaxAppendBytes, while always including at least one entry even if oversized.
func (n *Node) buildAppendBatch(nextIdx, lastIdx uint64) ([]*raftkvv1.LogEntry, uint64) {
	if nextIdx > lastIdx || nextIdx <= n.snapshotIndex {
		return nil, nextIdx - 1
	}
	var (
		batch      []*raftkvv1.LogEntry
		batchBytes int
	)
	for idx := nextIdx; idx <= lastIdx; idx++ {
		if len(batch) >= n.cfg.MaxAppendEntries {
			break
		}
		pos := idx - n.snapshotIndex - 1
		if pos >= uint64(len(n.entries)) {
			break
		}
		pb := entryToProto(n.entries[pos])
		entryBytes := proto.Size(pb)
		if len(batch) > 0 && batchBytes+entryBytes > n.cfg.MaxAppendBytes {
			break
		}
		batch = append(batch, pb)
		batchBytes += entryBytes
	}
	if len(batch) == 0 {
		return nil, nextIdx - 1
	}
	return batch, nextIdx + uint64(len(batch)) - 1
}

func (n *Node) advanceCommitIndex() {
	if n.role != RoleLeader {
		return
	}
	lastIdx, _ := n.lastLogIndexAndTerm()
	matches := make([]uint64, 0, len(n.members))
	for _, m := range n.members {
		if m.Role != snapshot.MemberVoter {
			continue
		}
		if m.ID == n.cfg.ID {
			matches = append(matches, lastIdx)
		} else {
			matches = append(matches, n.matchIndex[m.ID])
		}
	}
	if len(matches) == 0 {
		return
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	nIndex := matches[n.quorum()-1]

	// Raft §5.4.2 / Fig. 8 / Fig. 2 Leaders rule 4:
	// Only commit log entries from the leader's current term by counting replicas.
	if nIndex > n.commitIndex {
		if t, ok := n.termAt(nIndex); ok && t == n.currentTerm {
			n.commitIndex = nIndex
			n.resolveProposeWaiters()
			n.advanceApply()
			n.advanceReads()
			if n.pendingSelfRemove > 0 && n.commitIndex >= n.pendingSelfRemove {
				n.pendingSelfRemove = 0
				n.stepDown(n.currentTerm)
			}
		}
	}
}

func (n *Node) advanceApply() {
	if n.commitIndex <= n.lastQueuedApply {
		return
	}
	if n.cfg.ApplyCh == nil {
		n.lastQueuedApply = n.commitIndex
		n.lastApplied = n.commitIndex
		return
	}

	var toApply []ApplyMsg
	for idx := n.lastQueuedApply + 1; idx <= n.commitIndex; idx++ {
		if idx <= n.snapshotIndex {
			continue
		}
		pos := idx - n.snapshotIndex - 1
		if pos >= uint64(len(n.entries)) {
			break
		}
		e := n.entries[pos]
		toApply = append(toApply, ApplyMsg{
			CommandValid:  true,
			Command:       append([]byte(nil), e.Data...),
			CommandIndex:  e.Index,
			CommandTerm:   e.Term,
			CommandKind:   e.Kind,
			TimestampNano: e.TimestampUnixNano,
		})
		n.lastQueuedApply = idx
	}
	if len(toApply) == 0 {
		return
	}

	n.applyMu.Lock()
	n.applyQueue = append(n.applyQueue, toApply...)
	n.applyMu.Unlock()

	select {
	case n.applyNotify <- struct{}{}:
	default:
	}
}

func (n *Node) resolveProposeWaiters() {
	for idx, w := range n.proposeWaiters {
		if idx > n.commitIndex {
			continue
		}
		delete(n.proposeWaiters, idx)
		t, ok := n.termAt(idx)
		if ok && t == w.term {
			w.reply <- proposeReply{index: idx, term: w.term}
		} else {
			w.reply <- proposeReply{err: ErrLeadershipLost}
		}
	}
}

func (n *Node) failProposeWaiters(err error) {
	for idx, w := range n.proposeWaiters {
		delete(n.proposeWaiters, idx)
		w.reply <- proposeReply{err: err}
	}
}

func (n *Node) handleReadIndex(m readInbound) {
	n.handleReadIndexBatch([]readInbound{m})
}

func (n *Node) handleReadIndexBatch(reads []readInbound) {
	if n.role != RoleLeader {
		for _, m := range reads {
			m.reply <- readReply{err: ErrNotLeader}
		}
		return
	}
	// Dissertation §6.4: commit an entry from currentTerm before answering linearizable reads.
	targetIdx := max(n.commitIndex, n.noOpIndex)
	acks := map[string]bool{n.cfg.ID: true}
	var round uint64
	if n.quorum() > 1 {
		n.readRound++
		round = n.readRound
	}
	replies := make([]chan readReply, len(reads))
	for i, m := range reads {
		replies[i] = m.reply
	}
	pr := &pendingRead{
		readIndex: targetIdx,
		round:     round,
		acks:      acks,
		replies:   replies,
	}
	n.pendingReads = append(n.pendingReads, pr)
	if round > 0 {
		n.sendReadProbes(round)
	}
	n.advanceReads()
}

func (n *Node) sendReadProbes(round uint64) {
	lastIdx, lastTerm := n.lastLogIndexAndTerm()
	for _, peer := range n.votingPeers() {
		req := &raftkvv1.AppendEntriesRequest{
			Term:         n.currentTerm,
			LeaderId:     n.cfg.ID,
			PrevLogIndex: lastIdx,
			PrevLogTerm:  lastTerm,
			LeaderCommit: n.commitIndex,
		}
		n.sendReadProbeAsync(peer.ID, n.currentTerm, round, req)
	}
}

func (n *Node) sendReadProbeAsync(peerID string, reqTerm, round uint64, req *raftkvv1.AppendEntriesRequest) {
	n.rpcWg.Add(1)
	go func() {
		defer n.rpcWg.Done()
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
		defer cancel()
		start := time.Now()
		resp, err := n.cfg.Transport.SendAppendEntries(ctx, peerID, req)
		if n.cfg.OnAppendEntriesRPC != nil {
			n.cfg.OnAppendEntriesRPC(time.Since(start))
		}
		select {
		case n.rpcRespCh <- readProbeRespMsg{
			peerID:  peerID,
			reqTerm: reqTerm,
			round:   round,
			resp:    resp,
			err:     err,
		}:
		case <-n.stopCh:
		case <-n.doneCh:
		}
	}()
}

func (n *Node) handleReadProbeResp(m readProbeRespMsg) {
	if m.err != nil {
		return
	}
	if m.resp.GetTerm() > n.currentTerm {
		n.stepDown(m.resp.GetTerm())
		return
	}
	if n.role != RoleLeader || m.reqTerm != n.currentTerm || !n.isVoter(m.peerID) {
		return
	}
	n.lastPeerAck[m.peerID] = n.cfg.Clock.Now()
	for _, pr := range n.pendingReads {
		if pr.round > 0 && pr.round <= m.round {
			pr.acks[m.peerID] = true
		}
	}
	n.advanceReads()
}

func (n *Node) advanceReads() {
	if n.role != RoleLeader || len(n.pendingReads) == 0 {
		return
	}
	quorum := n.quorum()
	remaining := n.pendingReads[:0]
	for _, pr := range n.pendingReads {
		quorumMet := pr.round == 0 || len(pr.acks) >= quorum
		if quorumMet && n.commitIndex >= pr.readIndex && n.lastApplied >= pr.readIndex {
			for _, ch := range pr.replies {
				ch <- readReply{index: pr.readIndex}
			}
			continue
		}
		remaining = append(remaining, pr)
	}
	n.pendingReads = remaining
}

func (n *Node) failReadWaiters(err error) {
	for _, pr := range n.pendingReads {
		for _, ch := range pr.replies {
			ch <- readReply{err: err}
		}
	}
	n.pendingReads = nil
}

func (n *Node) appendLocalEntries(entries []wal.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	if err := n.cfg.Storage.AppendEntries(entries); err != nil {
		return err
	}
	for _, e := range entries {
		cp := e
		if e.Data != nil {
			cp.Data = append([]byte(nil), e.Data...)
		}
		n.entries = append(n.entries, cp)
		if cp.Kind == wal.EntryConfigChange {
			n.applyConfigEntry(cp)
		}
	}
	return nil
}

func (n *Node) truncateLocalAfter(index uint64) error {
	if err := n.cfg.Storage.TruncateAfter(index); err != nil {
		return err
	}
	if index < n.snapshotIndex {
		n.entries = nil
		n.rebuildMembership()
		return nil
	}
	keep := index - n.snapshotIndex
	if keep < uint64(len(n.entries)) {
		n.entries = n.entries[:keep]
	}
	n.rebuildMembership()
	return nil
}

func (n *Node) hasActiveQuorum() bool {
	if n.cfg.Clock.Since(n.becameLeaderAt) < n.cfg.ElectionTimeoutMin {
		return true
	}
	active := 0
	for _, m := range n.members {
		if m.Role != snapshot.MemberVoter {
			continue
		}
		if m.ID == n.cfg.ID {
			active++
			continue
		}
		ack, ok := n.lastPeerAck[m.ID]
		if ok && n.cfg.Clock.Since(ack) < n.cfg.ElectionTimeoutMin {
			active++
		}
	}
	return active >= n.quorum()
}

func (n *Node) peerAckSummary() string {
	var out string
	for _, m := range n.members {
		if m.Role != snapshot.MemberVoter || m.ID == n.cfg.ID {
			continue
		}
		if out != "" {
			out += ","
		}
		if ack, ok := n.lastPeerAck[m.ID]; ok {
			out += fmt.Sprintf("%s:%dms(inf=%d)", m.ID, n.cfg.Clock.Since(ack).Milliseconds(), n.inflight[m.ID])
		} else {
			out += fmt.Sprintf("%s:never(inf=%d)", m.ID, n.inflight[m.ID])
		}
	}
	return out
}

func (n *Node) isLogUpToDate(candLastIdx, candLastTerm uint64) bool {
	// Raft §5.4.1: compare last log entry terms; if equal, longer log wins.
	myIdx, myTerm := n.lastLogIndexAndTerm()
	if candLastTerm != myTerm {
		return candLastTerm > myTerm
	}
	return candLastIdx >= myIdx
}

func (n *Node) lastLogIndexAndTerm() (uint64, uint64) {
	if len(n.entries) == 0 {
		return n.snapshotIndex, n.snapshotTerm
	}
	last := n.entries[len(n.entries)-1]
	return last.Index, last.Term
}

func (n *Node) termAt(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	if index == n.snapshotIndex {
		return n.snapshotTerm, true
	}
	if index < n.snapshotIndex {
		return 0, false
	}
	pos := index - n.snapshotIndex - 1
	if pos >= uint64(len(n.entries)) {
		return 0, false
	}
	return n.entries[pos].Term, true
}

func (n *Node) lastIndexOfTerm(term uint64) (uint64, bool) {
	for i := len(n.entries) - 1; i >= 0; i-- {
		if n.entries[i].Term == term {
			return n.entries[i].Index, true
		}
	}
	if n.snapshotIndex > 0 && n.snapshotTerm == term {
		return n.snapshotIndex, true
	}
	return 0, false
}

func (n *Node) votingPeers() []snapshot.Member {
	var peers []snapshot.Member
	for _, m := range n.members {
		if m.ID != n.cfg.ID && m.Role == snapshot.MemberVoter {
			peers = append(peers, m)
		}
	}
	return peers
}

func (n *Node) isVoter(id string) bool {
	for _, m := range n.members {
		if m.ID == id && m.Role == snapshot.MemberVoter {
			return true
		}
	}
	return false
}

func (n *Node) quorum() int {
	voters := 0
	for _, m := range n.members {
		if m.Role == snapshot.MemberVoter {
			voters++
		}
	}
	return voters/2 + 1
}

func (n *Node) randElectionTimeout() time.Duration {
	span := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	if span <= 0 {
		return n.cfg.ElectionTimeoutMin
	}
	return n.cfg.ElectionTimeoutMin + time.Duration(n.rng.Int64N(int64(span)+1))
}

func (n *Node) resetElectionTimer() {
	n.electionTimer.Reset(n.randElectionTimeout())
}

func (n *Node) persistHardState() bool {
	hs := wal.HardState{
		Term:        n.currentTerm,
		VotedFor:    n.votedFor,
		CommitIndex: n.commitIndex,
	}
	if err := n.cfg.Storage.SaveHardState(hs); err != nil {
		n.failStop(err)
		return false
	}
	return true
}

func (n *Node) sendPreVoteAsync(peerID string, reqTerm uint64, req *raftkvv1.PreVoteRequest) {
	n.rpcWg.Add(1)
	go func() {
		defer n.rpcWg.Done()
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
		defer cancel()
		resp, err := n.cfg.Transport.SendPreVote(ctx, peerID, req)
		select {
		case n.rpcRespCh <- pvRespMsg{peerID: peerID, reqTerm: reqTerm, resp: resp, err: err}:
		case <-n.stopCh:
		case <-n.doneCh:
		}
	}()
}

func (n *Node) sendRequestVoteAsync(peerID string, reqTerm uint64, req *raftkvv1.RequestVoteRequest) {
	n.rpcWg.Add(1)
	go func() {
		defer n.rpcWg.Done()
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
		defer cancel()
		resp, err := n.cfg.Transport.SendRequestVote(ctx, peerID, req)
		select {
		case n.rpcRespCh <- rvRespMsg{peerID: peerID, reqTerm: reqTerm, resp: resp, err: err}:
		case <-n.stopCh:
		case <-n.doneCh:
		}
	}()
}

func (n *Node) sendAppendEntriesAsync(peerID string, reqTerm, prevIdx, lastSentIdx uint64, req *raftkvv1.AppendEntriesRequest) {
	timeout := n.cfg.RPCTimeout
	if len(req.GetEntries()) > 0 {
		timeout = n.cfg.AppendTimeout
	}
	ctx, cancel := context.WithTimeout(n.ctx, timeout)
	n.rpcWg.Add(1)
	go func() {
		defer n.rpcWg.Done()
		defer cancel()
		start := time.Now()
		resp, err := n.cfg.Transport.SendAppendEntries(ctx, peerID, req)
		if n.cfg.OnAppendEntriesRPC != nil {
			n.cfg.OnAppendEntriesRPC(time.Since(start))
		}
		select {
		case n.rpcRespCh <- aeRespMsg{
			peerID:       peerID,
			reqTerm:      reqTerm,
			prevLogIndex: prevIdx,
			lastSentIdx:  lastSentIdx,
			resp:         resp,
			err:          err,
		}:
		case <-n.stopCh:
		case <-n.doneCh:
		}
	}()
}

func (n *Node) handleLocalSnapshot(m snapInbound) {
	start := time.Now()
	if n.localSnapSaving {
		m.reply <- ErrSnapshotInProgress
		return
	}
	maxSnap := n.maxSnapBytes
	if maxSnap <= 0 {
		maxSnap = snapshot.MaxBodySize
	}
	if len(m.body) > maxSnap {
		n.cfg.Logger.Error("raft: local snapshot exceeds 512 MiB limit",
			"node_id", n.cfg.ID,
			"index", m.index,
			"size_bytes", len(m.body),
			"max_bytes", maxSnap,
		)
		m.reply <- fmt.Errorf("raft: snapshot size %d exceeds max %d", len(m.body), maxSnap)
		return
	}
	if m.index <= n.snapshotIndex {
		m.reply <- nil
		return
	}
	if m.index > n.commitIndex {
		m.reply <- fmt.Errorf("raft: cannot snapshot uncommitted index %d > commitIndex %d", m.index, n.commitIndex)
		return
	}
	// Avoid an endless chain of snapshots while transferring a snapshot to a lagging follower,
	// bounded by 2x snapshot_threshold entries (or 4x MaxAppendEntries) and 256 MiB log payload
	// so memory and WAL cannot grow unboundedly if the follower stalls permanently.
	if len(n.snapInflight) > 0 {
		maxDeferredEntries := max(n.cfg.SnapshotThreshold*2, uint64(n.cfg.MaxAppendEntries)*4) //nolint:gosec // MaxAppendEntries > 0 validated in NewNode
		if uint64(len(n.entries)) <= maxDeferredEntries && n.logPayloadBytes() <= maxDeferredSnapshotBytes {
			m.reply <- ErrSnapshotDeferred
			return
		}
	}
	term, ok := n.termAt(m.index)
	if !ok {
		m.reply <- fmt.Errorf("raft: term not found for snapshot index %d", m.index)
		return
	}

	snapMembers := n.membersUpToIndex(m.index)
	// Node.Snapshot already copied body into m.body before enqueueing; reuse it
	// directly so large snapshots do not allocate/copy hundreds of MiB on the loop.
	snap := snapshot.Snapshot{
		Header: snapshot.Header{
			Index:      m.index,
			Term:       term,
			Membership: snapMembers,
		},
		Body: m.body,
	}

	n.localSnapSaving = true
	n.localSnapReply = m.reply
	n.rpcWg.Add(1)
	go func() {
		defer n.rpcWg.Done()
		saveErr := n.cfg.Storage.SaveSnapshot(snap)
		select {
		case n.rpcRespCh <- localSnapSaveDoneMsg{
			snap:  snap,
			start: start,
			err:   saveErr,
		}:
		case <-n.stopCh:
		case <-n.doneCh:
		}
	}()
}

func (n *Node) handleLocalSnapSaveDone(msg localSnapSaveDoneMsg) {
	reply := n.localSnapReply
	n.localSnapSaving = false
	n.localSnapReply = nil
	if reply == nil {
		return
	}
	if msg.err != nil {
		reply <- fmt.Errorf("raft: save snapshot: %w", msg.err)
		return
	}
	index := msg.snap.Header.Index
	if index <= n.snapshotIndex {
		reply <- nil
		return
	}

	pos := index - n.snapshotIndex
	if pos < uint64(len(n.entries)) {
		rem := make([]wal.Entry, len(n.entries[pos:]))
		copy(rem, n.entries[pos:])
		n.entries = rem
	} else {
		n.entries = nil
	}
	n.snapshotIndex = index
	n.snapshotTerm = msg.snap.Header.Term
	cp := msg.snap
	n.latestSnap = &cp
	n.baseMembers = cloneMembers(msg.snap.Header.Membership)
	n.rebuildMembership()

	if err := n.cfg.Storage.CompactWAL(index); err != nil {
		reply <- fmt.Errorf("raft: compact wal: %w", err)
		return
	}
	if n.cfg.OnSnapshot != nil {
		n.cfg.OnSnapshot(time.Since(msg.start))
	}
	reply <- nil
}

func (n *Node) setLeader(id string) {
	n.leaderID = id
	if id != "" && id != n.lastKnownLeader {
		n.lastKnownLeader = id
		if n.cfg.OnLeaderChange != nil {
			n.cfg.OnLeaderChange(id)
		}
	}
}

func (n *Node) handleInstallSnapshot(m isInbound) {
	req := m.req
	// Fig. 2 All Servers rule.
	if req.GetTerm() > n.currentTerm {
		n.stepDown(req.GetTerm())
		if n.failedStop {
			return
		}
	}
	// Fig. 13 rule 1: reply immediately if term < currentTerm.
	if req.GetTerm() < n.currentTerm {
		m.reply <- isHandleReply{resp: &raftkvv1.InstallSnapshotResponse{Term: n.currentTerm}}
		return
	}

	if n.role != RoleFollower {
		n.role = RoleFollower
		clear(n.preVotesGranted)
		clear(n.votesGranted)
		clear(n.inflight)
		n.cancelAllSnapshots()
		n.heartbeatTimer.Stop()
	}
	n.setLeader(req.GetLeaderId())
	n.resolveTransferWaiter(n.leaderID)
	n.lastLeaderContact = n.cfg.Clock.Now()
	n.resetElectionTimer()

	snapIdx := req.GetLastIncludedIndex()
	snapTerm := req.GetLastIncludedTerm()
	if snapIdx <= n.snapshotIndex || snapIdx <= n.commitIndex {
		m.reply <- isHandleReply{resp: &raftkvv1.InstallSnapshotResponse{Term: n.currentTerm}}
		return
	}

	if n.recvSnapSaving {
		// Coalesce same-term duplicate retries onto the in-flight save so we neither
		// spawn overlapping disk writes nor ack before the snapshot is durable.
		if req.GetTerm() == n.recvSnapTerm && snapIdx <= n.recvSnapIdx {
			n.recvSnapWaiters = append(n.recvSnapWaiters, recvSnapWaiter{reply: m.reply})
			return
		}
		if n.pendingRecvSnap != nil {
			pReq := n.pendingRecvSnap.req
			if req.GetTerm() > pReq.GetTerm() || (req.GetTerm() == pReq.GetTerm() && snapIdx > pReq.GetLastIncludedIndex()) {
				n.pendingRecvSnap.reply <- isHandleReply{err: ErrSnapshotDeferred}
				cp := m
				n.pendingRecvSnap = &cp
			} else {
				m.reply <- isHandleReply{err: ErrSnapshotDeferred}
			}
			return
		}
		cp := m
		n.pendingRecvSnap = &cp
		return
	}

	members := membersFromProto(req.GetMembership())
	if len(members) == 0 {
		members = cloneMembers(n.members)
	}
	snap := snapshot.Snapshot{
		Header: snapshot.Header{
			Index:      snapIdx,
			Term:       snapTerm,
			Membership: members,
		},
		Body: append([]byte(nil), req.GetData()...),
	}

	n.recvSnapSaving = true
	n.recvSnapTerm = req.GetTerm()
	n.recvSnapIdx = snapIdx
	reqTerm := req.GetTerm()
	n.rpcWg.Add(1)
	go func() {
		defer n.rpcWg.Done()
		saveErr := n.cfg.Storage.SaveSnapshot(snap)
		select {
		case n.rpcRespCh <- recvSnapSaveDoneMsg{
			reqTerm: reqTerm,
			snap:    snap,
			reply:   m.reply,
			err:     saveErr,
		}:
		case <-n.stopCh:
		case <-n.doneCh:
		}
	}()
}

func (n *Node) handleRecvSnapSaveDone(msg recvSnapSaveDoneMsg) {
	waiters := n.recvSnapWaiters
	n.recvSnapWaiters = nil
	n.recvSnapSaving = false
	n.recvSnapTerm = 0
	n.recvSnapIdx = 0

	if msg.err != nil {
		n.pendingRecvSnap = nil
		n.failStop(msg.err)
		return
	}

	snap := msg.snap
	snapIdx := snap.Header.Index
	snapTerm := snap.Header.Term

	replyAll := func(resp *raftkvv1.InstallSnapshotResponse) {
		msg.reply <- isHandleReply{resp: resp}
		for _, w := range waiters {
			w.reply <- isHandleReply{resp: &raftkvv1.InstallSnapshotResponse{Term: resp.GetTerm()}}
		}
	}

	// Re-check term, role, commitIndex, and snapshotIndex after async SaveSnapshot
	// completes, as heartbeats, votes, or AppendEntries may have advanced state.
	switch {
	case n.currentTerm != msg.reqTerm || n.role == RoleCandidate || n.role == RoleLeader:
		replyAll(&raftkvv1.InstallSnapshotResponse{Term: n.currentTerm})
	case snapIdx <= n.snapshotIndex || snapIdx <= n.commitIndex:
		replyAll(&raftkvv1.InstallSnapshotResponse{Term: n.currentTerm})
	default:
		if n.role != RoleFollower {
			n.role = RoleFollower
			clear(n.preVotesGranted)
			clear(n.votesGranted)
			clear(n.inflight)
			n.cancelAllSnapshots()
			n.heartbeatTimer.Stop()
		}
		// Fig. 13 rule 6: if existing log entry has same index and term as snapshot's
		// last included entry, retain log entries following it; otherwise discard log.
		kept := ([]wal.Entry)(nil)
		if t, ok := n.termAt(snapIdx); ok && t == snapTerm {
			pos := snapIdx - n.snapshotIndex
			if pos < uint64(len(n.entries)) {
				kept = make([]wal.Entry, len(n.entries[pos:]))
				copy(kept, n.entries[pos:])
			}
		} else if err := n.cfg.Storage.TruncateAfter(0); err != nil {
			n.pendingRecvSnap = nil
			n.failStop(err)
			return
		}
		n.entries = kept
		n.snapshotIndex = snapIdx
		n.snapshotTerm = snapTerm
		cp := snap
		n.latestSnap = &cp
		n.baseMembers = cloneMembers(snap.Header.Membership)
		n.rebuildMembership()
		if err := n.cfg.Storage.CompactWAL(snapIdx); err != nil {
			n.cfg.Logger.Warn("raft: compact WAL after InstallSnapshot failed",
				"node_id", n.cfg.ID,
				"err", err,
			)
		}

		if snapIdx > n.commitIndex {
			n.commitIndex = snapIdx
		}
		if snapIdx > n.lastQueuedApply {
			n.lastQueuedApply = snapIdx
		}

		if n.cfg.ApplyCh == nil {
			if snapIdx > n.lastApplied {
				n.lastApplied = snapIdx
			}
		} else {
			n.applyMu.Lock()
			n.applyQueue = append(n.applyQueue, ApplyMsg{
				SnapshotValid: true,
				Snapshot:      snap,
			})
			n.applyMu.Unlock()
			select {
			case n.applyNotify <- struct{}{}:
			default:
			}
		}
		replyAll(&raftkvv1.InstallSnapshotResponse{Term: n.currentTerm})
	}

	if n.pendingRecvSnap != nil && !n.failedStop {
		next := *n.pendingRecvSnap
		n.pendingRecvSnap = nil
		n.handleInstallSnapshot(next)
	}
}

func (n *Node) maybeSendSnapshot(peerID string) {
	if _, active := n.snapInflight[peerID]; active || n.latestSnap == nil {
		return
	}
	maxSnap := n.maxSnapBytes
	if maxSnap <= 0 {
		maxSnap = snapshot.MaxBodySize
	}
	if len(n.latestSnap.Body) > maxSnap {
		n.cfg.Logger.Error("raft: cannot replicate snapshot exceeding 512 MiB limit",
			"node_id", n.cfg.ID,
			"term", n.currentTerm,
			"peer", peerID,
			"snapshot_index", n.latestSnap.Header.Index,
			"size_bytes", len(n.latestSnap.Body),
			"max_bytes", maxSnap,
		)
		return
	}
	ctx, cancel := context.WithCancel(n.ctx)
	n.snapInflight[peerID] = activeSnapTransfer{term: n.currentTerm, cancel: cancel}
	n.inflight[peerID]++
	req := &raftkvv1.InstallSnapshotRequest{
		Term:              n.currentTerm,
		LeaderId:          n.cfg.ID,
		LastIncludedIndex: n.latestSnap.Header.Index,
		LastIncludedTerm:  n.latestSnap.Header.Term,
		Membership:        membersToProto(n.latestSnap.Header.Membership),
		Offset:            0,
		Data:              append([]byte(nil), n.latestSnap.Body...),
		Done:              true,
	}
	n.sendInstallSnapshotAsync(ctx, cancel, peerID, n.currentTerm, n.latestSnap.Header.Index, req)
}

func (n *Node) handleInstallSnapshotResp(m isRespMsg) {
	if tr, ok := n.snapInflight[m.peerID]; ok && tr.term == m.reqTerm {
		tr.cancel()
		delete(n.snapInflight, m.peerID)
		if n.inflight[m.peerID] > 0 {
			n.inflight[m.peerID]--
		}
	}
	if m.err != nil {
		if n.role == RoleLeader && m.reqTerm == n.currentTerm && !errors.Is(m.err, context.Canceled) {
			now := n.cfg.Clock.Now()
			lastWarn, hasWarned := n.lastSnapWarn[m.peerID]
			if !hasWarned || now.Sub(lastWarn) >= appendErrWarnInterval {
				n.lastSnapWarn[m.peerID] = now
				n.cfg.Logger.Warn("raft: InstallSnapshot RPC failed",
					"node_id", n.cfg.ID,
					"term", n.currentTerm,
					"role", n.role.String(),
					"peer", m.peerID,
					"snapshot_index", m.snapIndex,
					"err", m.err,
				)
			}
		}
		return
	}
	delete(n.lastSnapWarn, m.peerID)
	resp := m.resp
	if resp.GetTerm() > n.currentTerm {
		n.stepDown(resp.GetTerm())
		return
	}
	if n.role != RoleLeader || m.reqTerm != n.currentTerm {
		return
	}
	n.lastPeerAck[m.peerID] = n.cfg.Clock.Now()
	if m.snapIndex > n.matchIndex[m.peerID] {
		n.matchIndex[m.peerID] = m.snapIndex
	}
	if n.nextIndex[m.peerID] <= n.matchIndex[m.peerID] {
		n.nextIndex[m.peerID] = n.matchIndex[m.peerID] + 1
	}
	n.advanceCommitIndex()
	n.replicateToPeer(m.peerID, false)
}

func (n *Node) sendInstallSnapshotAsync(ctx context.Context, cancel context.CancelFunc, peerID string, reqTerm, snapIndex uint64, req *raftkvv1.InstallSnapshotRequest) {
	n.rpcWg.Add(1)
	go func() {
		defer n.rpcWg.Done()
		defer cancel()
		resp, err := n.cfg.Transport.SendInstallSnapshot(ctx, peerID, req)
		select {
		case n.rpcRespCh <- isRespMsg{
			peerID:    peerID,
			reqTerm:   reqTerm,
			snapIndex: snapIndex,
			resp:      resp,
			err:       err,
		}:
		case <-n.stopCh:
		case <-n.doneCh:
		}
	}()
}

func (n *Node) sendSnapshotHeartbeatAsync(peerID string, reqTerm uint64) {
	if n.keepaliveInflight[peerID] {
		return
	}
	n.keepaliveInflight[peerID] = true
	lastIdx, lastTerm := n.lastLogIndexAndTerm()
	req := &raftkvv1.AppendEntriesRequest{
		Term:         reqTerm,
		LeaderId:     n.cfg.ID,
		PrevLogIndex: lastIdx,
		PrevLogTerm:  lastTerm,
		LeaderCommit: n.commitIndex,
	}
	n.rpcWg.Add(1)
	go func() {
		defer n.rpcWg.Done()
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
		defer cancel()
		resp, err := n.cfg.Transport.SendAppendEntries(ctx, peerID, req)
		select {
		case n.rpcRespCh <- snapshotHeartbeatRespMsg{
			peerID:  peerID,
			reqTerm: reqTerm,
			resp:    resp,
			err:     err,
		}:
		case <-n.stopCh:
		case <-n.doneCh:
		}
	}()
}

func (n *Node) handleSnapshotHeartbeatResp(m snapshotHeartbeatRespMsg) {
	if n.role == RoleLeader && m.reqTerm == n.currentTerm {
		delete(n.keepaliveInflight, m.peerID)
	}
	if m.err != nil {
		return
	}
	if m.resp.GetTerm() > n.currentTerm {
		n.stepDown(m.resp.GetTerm())
		return
	}
	if n.role != RoleLeader || m.reqTerm != n.currentTerm {
		return
	}
	n.lastPeerAck[m.peerID] = n.cfg.Clock.Now()
}

func (n *Node) cancelSnapshot(peerID string) {
	if tr, ok := n.snapInflight[peerID]; ok {
		tr.cancel()
		delete(n.snapInflight, peerID)
	}
}

func (n *Node) cancelAllSnapshots() {
	for peerID, tr := range n.snapInflight {
		tr.cancel()
		delete(n.snapInflight, peerID)
	}
}

func (n *Node) logPayloadBytes() int {
	var total int
	for _, e := range n.entries {
		total += len(e.Data)
	}
	return total
}

func cloneMembers(in []snapshot.Member) []snapshot.Member {
	out := make([]snapshot.Member, len(in))
	copy(out, in)
	return out
}

func membersToProto(in []snapshot.Member) []*raftkvv1.Member {
	out := make([]*raftkvv1.Member, len(in))
	for i, m := range in {
		role := raftkvv1.MemberRole_MEMBER_ROLE_VOTER
		if m.Role == snapshot.MemberLearner {
			role = raftkvv1.MemberRole_MEMBER_ROLE_LEARNER
		}
		out[i] = &raftkvv1.Member{
			Id:       m.ID,
			RaftAddr: m.RaftAddr,
			Role:     role,
		}
	}
	return out
}

func membersFromProto(in []*raftkvv1.Member) []snapshot.Member {
	if len(in) == 0 {
		return nil
	}
	out := make([]snapshot.Member, len(in))
	for i, m := range in {
		role := snapshot.MemberVoter
		if m.GetRole() == raftkvv1.MemberRole_MEMBER_ROLE_LEARNER {
			role = snapshot.MemberLearner
		}
		out[i] = snapshot.Member{
			ID:       m.GetId(),
			RaftAddr: m.GetRaftAddr(),
			Role:     role,
		}
	}
	return out
}

func entryToProto(e wal.Entry) *raftkvv1.LogEntry {
	var kind raftkvv1.EntryKind
	switch e.Kind {
	case wal.EntryNormal:
		kind = raftkvv1.EntryKind_ENTRY_KIND_NORMAL
	case wal.EntryNoOp:
		kind = raftkvv1.EntryKind_ENTRY_KIND_NO_OP
	case wal.EntryConfigChange:
		kind = raftkvv1.EntryKind_ENTRY_KIND_CONFIG_CHANGE
	default:
		kind = raftkvv1.EntryKind_ENTRY_KIND_UNSPECIFIED
	}
	return &raftkvv1.LogEntry{
		Index:             e.Index,
		Term:              e.Term,
		Kind:              kind,
		TimestampUnixNano: e.TimestampUnixNano,
		Data:              append([]byte(nil), e.Data...),
	}
}

func entryFromProto(pb *raftkvv1.LogEntry) wal.Entry {
	var kind wal.EntryKind
	switch pb.GetKind() {
	case raftkvv1.EntryKind_ENTRY_KIND_NO_OP:
		kind = wal.EntryNoOp
	case raftkvv1.EntryKind_ENTRY_KIND_CONFIG_CHANGE:
		kind = wal.EntryConfigChange
	default:
		kind = wal.EntryNormal
	}
	return wal.Entry{
		Index:             pb.GetIndex(),
		Term:              pb.GetTerm(),
		Kind:              kind,
		TimestampUnixNano: pb.GetTimestampUnixNano(),
		Data:              append([]byte(nil), pb.GetData()...),
	}
}

// Verify interface satisfaction at compile time.
var _ transport.Handler = (*Node)(nil)
