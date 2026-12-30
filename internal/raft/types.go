package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/roohi147/raftkv/internal/clock"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/transport"
	"github.com/roohi147/raftkv/internal/wal"
)

// Role represents a Raft node's current consensus role.
type Role uint8

const (
	// RoleFollower passively replicates entries from the leader (Fig. 2).
	RoleFollower Role = iota
	// RolePreCandidate probes peers before incrementing term (Dissertation §9.6).
	RolePreCandidate
	// RoleCandidate requests votes to become leader (Fig. 2).
	RoleCandidate
	// RoleLeader handles client proposals and replicates logs (Fig. 2).
	RoleLeader
)

// String returns the lowercase human-readable name of Role.
func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "follower"
	case RolePreCandidate:
		return "pre-candidate"
	case RoleCandidate:
		return "candidate"
	case RoleLeader:
		return "leader"
	default:
		return fmt.Sprintf("unknown(%d)", r)
	}
}

var (
	// ErrNodeStopped indicates the Raft node has been stopped.
	ErrNodeStopped = errors.New("raft: node stopped")

	// ErrNotLeader indicates the node is not currently the cluster leader.
	ErrNotLeader = errors.New("raft: not leader")

	// ErrLeadershipLost indicates leadership changed before a proposal committed.
	ErrLeadershipLost = errors.New("raft: leadership lost before commit")

	// ErrConfigChangePending indicates another uncommitted membership change is in flight.
	ErrConfigChangePending = errors.New("raft: membership change already in progress")

	// ErrNoCurrentTermCommit indicates leader has not committed an entry in its current term yet (§4.1).
	ErrNoCurrentTermCommit = errors.New("raft: leader has no commit in current term yet")

	// ErrMemberExists indicates the node is already a cluster member.
	ErrMemberExists = errors.New("raft: member already exists")

	// ErrMemberNotFound indicates the target node is not a cluster member.
	ErrMemberNotFound = errors.New("raft: member not found")

	// ErrRemoveLastVoter indicates removing the sole remaining voting member is forbidden.
	ErrRemoveLastVoter = errors.New("raft: cannot remove last voter")

	// ErrTransferringLeadership indicates the leader is paused while transferring leadership (§3.10).
	ErrTransferringLeadership = errors.New("raft: leadership transfer in progress")

	// ErrInvalidTransferTarget indicates the target node is not an eligible voting peer.
	ErrInvalidTransferTarget = errors.New("raft: invalid leadership transfer target")

	// ErrStorageFailure indicates a fatal persistence error that fail-stopped the node.
	ErrStorageFailure = errors.New("raft: storage failure")

	// ErrSnapshotDeferred indicates compaction was delayed because an InstallSnapshot transfer is active.
	ErrSnapshotDeferred = errors.New("raft: snapshot deferred while InstallSnapshot transfer is active")

	// ErrSnapshotInProgress indicates a local snapshot save is already running in the background.
	ErrSnapshotInProgress = errors.New("raft: local snapshot save already in progress")
)

// ConfigChangeOp identifies a single-server membership operation (Dissertation §4.1).
type ConfigChangeOp string

const (
	// ConfigAddLearner adds a new non-voting learner node.
	ConfigAddLearner ConfigChangeOp = "add_learner"
	// ConfigPromoteLearner promotes a learner to a voting member.
	ConfigPromoteLearner ConfigChangeOp = "promote_learner"
	// ConfigRemoveNode removes a node from the cluster configuration.
	ConfigRemoveNode ConfigChangeOp = "remove_node"
)

// ConfigChange describes a single-server membership transition persisted in the Raft log.
type ConfigChange struct {
	Op       ConfigChangeOp `json:"op"`
	NodeID   string         `json:"node_id"`
	RaftAddr string         `json:"raft_addr,omitempty"`
}

// MarshalConfigChange serializes a ConfigChange entry payload.
func MarshalConfigChange(cc ConfigChange) ([]byte, error) {
	return json.Marshal(cc)
}

// UnmarshalConfigChange deserializes a ConfigChange entry payload.
func UnmarshalConfigChange(data []byte) (ConfigChange, error) {
	var cc ConfigChange
	if err := json.Unmarshal(data, &cc); err != nil {
		return ConfigChange{}, err
	}
	return cc, nil
}

// ApplyMsg delivers committed log entries or installed snapshots in log order
// to the state machine.
type ApplyMsg struct {
	CommandValid  bool
	Command       []byte
	CommandIndex  uint64
	CommandTerm   uint64
	CommandKind   wal.EntryKind
	TimestampNano int64

	SnapshotValid bool
	Snapshot      snapshot.Snapshot
}

// Config configures a Raft Node.
type Config struct {
	ID                 string
	Peers              []snapshot.Member
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	RPCTimeout         time.Duration
	AppendTimeout      time.Duration
	MaxAppendEntries   int
	MaxAppendBytes     int
	MaxInflightAppends int
	SnapshotThreshold  uint64
	Seed               int64
	Clock              clock.Clock
	Transport          transport.Transport
	Storage            Storage
	ApplyCh            chan<- ApplyMsg
	Logger             *slog.Logger

	OnElection             func()
	OnElectionDuration     func(time.Duration)
	OnLeaderChange         func(leaderID string)
	OnAppendEntriesRPC     func(time.Duration)
	OnAppendEntriesFailure func(reason string)
	OnSnapshot             func(time.Duration)
}

// Status is a thread-safe snapshot of a Node's consensus state.
type Status struct {
	ID            string
	Role          Role
	Term          uint64
	VotedFor      string
	LeaderID      string
	CommitIndex   uint64
	LastApplied   uint64
	LastLogIndex  uint64
	LastLogTerm   uint64
	SnapshotIndex uint64
	Members       []snapshot.Member
	MatchIndex    map[string]uint64
}

// Storage abstracts durable persistence of Raft HardState, log entries, and snapshots.
type Storage interface {
	Load() (wal.RecoveryState, snapshot.Snapshot, bool, error)
	SaveHardState(hs wal.HardState) error
	AppendEntries(entries []wal.Entry) error
	TruncateAfter(index uint64) error
	SaveSnapshot(snap snapshot.Snapshot) error
	CompactWAL(upToIndex uint64) error
	Close() error
}

// MemStorage is an in-memory Storage implementation for deterministic unit and chaos tests.
type MemStorage struct {
	mu         sync.Mutex
	hs         wal.HardState
	hasHS      bool
	entries    []wal.Entry
	snap       snapshot.Snapshot
	hasSnap    bool
	saveHook   func(wal.HardState) error
	appendHook func([]wal.Entry) error
}

// NewMemStorage creates an empty MemStorage.
func NewMemStorage() *MemStorage {
	return &MemStorage{}
}

// SetSaveHardStateHook installs an optional test hook invoked on SaveHardState.
func (m *MemStorage) SetSaveHardStateHook(fn func(wal.HardState) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.saveHook = fn
}

// SetAppendEntriesHook installs an optional test hook invoked on AppendEntries.
func (m *MemStorage) SetAppendEntriesHook(fn func([]wal.Entry) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.appendHook = fn
}

// Load returns the persisted HardState, log entries, and latest snapshot.
func (m *MemStorage) Load() (wal.RecoveryState, snapshot.Snapshot, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entries := make([]wal.Entry, len(m.entries))
	for i, e := range m.entries {
		cp := e
		if e.Data != nil {
			cp.Data = append([]byte(nil), e.Data...)
		}
		entries[i] = cp
	}

	var snapCopy snapshot.Snapshot
	if m.hasSnap {
		snapCopy = m.snap
		snapCopy.Body = append([]byte(nil), m.snap.Body...)
	}

	return wal.RecoveryState{
		Entries:      entries,
		HardState:    m.hs,
		HasHardState: m.hasHS,
	}, snapCopy, m.hasSnap, nil
}

// SaveHardState persists Raft HardState in memory.
func (m *MemStorage) SaveHardState(hs wal.HardState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.saveHook != nil {
		if err := m.saveHook(hs); err != nil {
			return err
		}
	}
	m.hs = hs
	m.hasHS = true
	return nil
}

// AppendEntries appends log entries in memory.
func (m *MemStorage) AppendEntries(entries []wal.Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.appendHook != nil {
		if err := m.appendHook(entries); err != nil {
			return err
		}
	}
	for _, e := range entries {
		cp := e
		if e.Data != nil {
			cp.Data = append([]byte(nil), e.Data...)
		}
		m.entries = append(m.entries, cp)
	}
	return nil
}

// TruncateAfter removes entries with Index > index.
func (m *MemStorage) TruncateAfter(index uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	kept := m.entries[:0]
	for _, e := range m.entries {
		if e.Index <= index {
			kept = append(kept, e)
		}
	}
	m.entries = kept
	return nil
}

// SaveSnapshot stores a snapshot in memory.
func (m *MemStorage) SaveSnapshot(snap snapshot.Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := snap
	cp.Body = append([]byte(nil), snap.Body...)
	m.snap = cp
	m.hasSnap = true
	return nil
}

// CompactWAL removes in-memory entries with Index <= upToIndex.
func (m *MemStorage) CompactWAL(upToIndex uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var kept []wal.Entry
	for _, e := range m.entries {
		if e.Index > upToIndex {
			kept = append(kept, e)
		}
	}
	m.entries = kept
	return nil
}

// Close is a no-op for MemStorage.
func (m *MemStorage) Close() error {
	return nil
}

// WALStorage implements Storage on top of internal/wal and internal/snapshot.
type WALStorage struct {
	wal     *wal.WAL
	initial wal.RecoveryState
	snaps   *snapshot.Store
}

// NewWALStorage wraps a WAL, its initial RecoveryState, and a Snapshot Store as Raft Storage.
func NewWALStorage(w *wal.WAL, initial wal.RecoveryState, s *snapshot.Store) (*WALStorage, error) {
	if w == nil || s == nil {
		return nil, errors.New("raft: wal and snapshot store are required")
	}
	return &WALStorage{wal: w, initial: initial, snaps: s}, nil
}

// Load returns the WAL recovery state and latest valid snapshot.
func (ws *WALStorage) Load() (wal.RecoveryState, snapshot.Snapshot, bool, error) {
	snap, err := ws.snaps.LoadLatest()
	if err != nil {
		if errors.Is(err, snapshot.ErrNotFound) {
			return ws.initial, snapshot.Snapshot{}, false, nil
		}
		return wal.RecoveryState{}, snapshot.Snapshot{}, false, err
	}
	return ws.initial, snap, true, nil
}

// SaveHardState delegates HardState persistence to the WAL.
func (ws *WALStorage) SaveHardState(hs wal.HardState) error {
	return ws.wal.SaveHardState(hs)
}

// AppendEntries delegates log entry persistence to the WAL.
func (ws *WALStorage) AppendEntries(entries []wal.Entry) error {
	return ws.wal.AppendEntries(entries)
}

// TruncateAfter delegates log conflict truncation to the WAL.
func (ws *WALStorage) TruncateAfter(index uint64) error {
	return ws.wal.TruncateAfter(index)
}

// SaveSnapshot atomically persists a snapshot and records a WAL snapshot marker.
func (ws *WALStorage) SaveSnapshot(snap snapshot.Snapshot) error {
	if _, err := ws.snaps.Save(snap); err != nil {
		return err
	}
	return ws.wal.SaveSnapshotMarker(wal.SnapshotMarker{
		Index: snap.Header.Index,
		Term:  snap.Header.Term,
	})
}

// CompactWAL removes WAL segments fully covered by upToIndex.
func (ws *WALStorage) CompactWAL(upToIndex uint64) error {
	return ws.wal.Compact(upToIndex)
}

// Close closes the underlying WAL.
func (ws *WALStorage) Close() error {
	return ws.wal.Close()
}
