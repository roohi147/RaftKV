package raft

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/clock"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/transport"
	"github.com/roohi147/raftkv/internal/wal"
)

func testSeed(t *testing.T) int64 {
	t.Helper()
	seed := time.Now().UnixNano()
	if s := os.Getenv("RAFTKV_SEED"); s != "" {
		parsed, err := strconv.ParseInt(s, 10, 64)
		require.NoError(t, err, "invalid RAFTKV_SEED")
		seed = parsed
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("FAILED with RAFTKV_SEED=%d", seed)
		}
	})
	return seed
}

type simCluster struct {
	net     *transport.SimNet
	nodes   map[string]*Node
	stores  map[string]Storage
	trans   map[string]*transport.SimTransport
	members []snapshot.Member
	seed    int64
}

// buildSimCluster creates a 3- or N-node SimNet cluster cleanly.
func buildSimCluster(t *testing.T, ids []string, seed int64, storages map[string]Storage) *simCluster {
	t.Helper()

	net := transport.NewSimNet(seed, nil)
	members := make([]snapshot.Member, len(ids))
	for i, id := range ids {
		members[i] = snapshot.Member{ID: id, RaftAddr: id, Role: snapshot.MemberVoter}
	}

	c := &simCluster{
		net:     net,
		nodes:   make(map[string]*Node, len(ids)),
		stores:  make(map[string]Storage, len(ids)),
		trans:   make(map[string]*transport.SimTransport, len(ids)),
		members: members,
		seed:    seed,
	}

	for idx, id := range ids {
		var st Storage
		if storages != nil && storages[id] != nil {
			st = storages[id]
		} else {
			st = NewMemStorage()
		}
		c.stores[id] = st

		// Use a forwarding handler wired immediately after NewNode returns.
		fwd := &lateHandler{}
		tr := net.Register(id, fwd)
		for _, peer := range ids {
			if peer != id {
				tr.AddPeer(peer, peer)
			}
		}
		c.trans[id] = tr

		node, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  12 * time.Millisecond,
			ElectionTimeoutMin: 65 * time.Millisecond,
			ElectionTimeoutMax: 130 * time.Millisecond,
			RPCTimeout:         30 * time.Millisecond,
			Seed:               seed + int64(idx+1)*31,
			Clock:              clock.NewReal(),
			Transport:          tr,
			Storage:            st,
		})
		require.NoError(t, err)
		fwd.set(node)
		c.nodes[id] = node
	}

	t.Cleanup(func() {
		c.stopAll()
	})
	return c
}

type lateHandler struct {
	mu sync.RWMutex
	h  transport.Handler
}

func (l *lateHandler) set(h transport.Handler) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.h = h
}

func (l *lateHandler) get() transport.Handler {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.h
}

func (l *lateHandler) HandleRequestVote(ctx context.Context, r *raftkvv1.RequestVoteRequest) (*raftkvv1.RequestVoteResponse, error) {
	h := l.get()
	if h == nil {
		return nil, ErrNodeStopped
	}
	return h.HandleRequestVote(ctx, r)
}

func (l *lateHandler) HandlePreVote(ctx context.Context, r *raftkvv1.PreVoteRequest) (*raftkvv1.PreVoteResponse, error) {
	h := l.get()
	if h == nil {
		return nil, ErrNodeStopped
	}
	return h.HandlePreVote(ctx, r)
}

func (l *lateHandler) HandleAppendEntries(ctx context.Context, r *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error) {
	h := l.get()
	if h == nil {
		return nil, ErrNodeStopped
	}
	return h.HandleAppendEntries(ctx, r)
}

func (l *lateHandler) HandleInstallSnapshot(ctx context.Context, r *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error) {
	h := l.get()
	if h == nil {
		return nil, ErrNodeStopped
	}
	return h.HandleInstallSnapshot(ctx, r)
}

func (l *lateHandler) HandleTimeoutNow(ctx context.Context, r *raftkvv1.TimeoutNowRequest) (*raftkvv1.TimeoutNowResponse, error) {
	h := l.get()
	if h == nil {
		return nil, ErrNodeStopped
	}
	return h.HandleTimeoutNow(ctx, r)
}

func (c *simCluster) startAll() {
	for _, n := range c.nodes {
		n.Start()
	}
}

func (c *simCluster) stopAll() {
	for _, n := range c.nodes {
		n.Stop()
	}
	c.net.Close()
}

func (c *simCluster) waitForSingleLeader(t *testing.T, ids []string) (string, uint64) {
	t.Helper()
	var leaderID string
	var leaderTerm uint64

	require.Eventually(t, func() bool {
		leaders := 0
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		var foundID string
		var foundTerm uint64
		for _, id := range ids {
			st, err := c.nodes[id].Status(ctx)
			if err != nil {
				continue
			}
			if st.Role == RoleLeader {
				leaders++
				foundID = st.ID
				foundTerm = st.Term
			}
		}
		if leaders != 1 {
			return false
		}
		leaderID = foundID
		leaderTerm = foundTerm
		return true
	}, 3*time.Second, 10*time.Millisecond)

	return leaderID, leaderTerm
}

func TestInitialElectionAndReElectionAfterLeaderCrash(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildSimCluster(t, ids, seed, nil)
	c.startAll()

	leader1, term1 := c.waitForSingleLeader(t, ids)
	require.GreaterOrEqual(t, term1, uint64(1))

	// Disconnect/stop leader1 and verify remaining two nodes elect a new leader.
	c.net.Isolate(leader1)
	c.nodes[leader1].Stop()

	var remaining []string
	for _, id := range ids {
		if id != leader1 {
			remaining = append(remaining, id)
		}
	}

	leader2, term2 := c.waitForSingleLeader(t, remaining)
	require.NotEqual(t, leader1, leader2)
	require.Greater(t, term2, term1)
}

func TestNoLeaderWithoutQuorum(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildSimCluster(t, ids, seed, nil)
	c.startAll()

	leader, _ := c.waitForSingleLeader(t, ids)

	// Partition every node from every other node -> nobody has quorum.
	c.net.Partition([]string{"n1"}, []string{"n2", "n3"})
	c.net.Partition([]string{"n2"}, []string{"n3"})

	// Leader must step down via CheckQuorum, and no node can become leader.
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		for _, id := range ids {
			st, err := c.nodes[id].Status(ctx)
			if err != nil || st.Role == RoleLeader {
				return false
			}
		}
		return true
	}, 2*time.Second, 10*time.Millisecond)

	// Verify old leader specifically stepped down.
	st, err := c.nodes[leader].Status(context.Background())
	require.NoError(t, err)
	require.NotEqual(t, RoleLeader, st.Role)
}

func TestPreVotePreventsTermInflationOnPartitionRejoin(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildSimCluster(t, ids, seed, nil)
	c.startAll()

	leader1, term1 := c.waitForSingleLeader(t, ids)

	// Pick a follower and isolate it for multiple election timeouts.
	var follower string
	for _, id := range ids {
		if id != leader1 {
			follower = id
			break
		}
	}
	c.net.Isolate(follower)

	// Wait long enough for isolated follower to trigger several election timeouts.
	time.Sleep(300 * time.Millisecond)

	// Isolated follower must remain in term1 (PreVote must NOT increment currentTerm).
	stF, err := c.nodes[follower].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, term1, stF.Term)
	require.NotEqual(t, RoleLeader, stF.Role)

	// Heal partition and verify the cluster term stays at term1 with same leader!
	c.net.Heal()
	time.Sleep(150 * time.Millisecond)

	stL, err := c.nodes[leader1].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, RoleLeader, stL.Role)
	require.Equal(t, term1, stL.Term)

	stF2, err := c.nodes[follower].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, RoleFollower, stF2.Role)
	require.Equal(t, term1, stF2.Term)
	require.Equal(t, leader1, stF2.LeaderID)
}

func TestCheckQuorumLeaderStepDownDeterministic(t *testing.T) {
	t.Parallel()

	fc := clock.NewFake(time.Unix(1000, 0))
	net := transport.NewSimNet(7, fc)
	defer net.Close()

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", RaftAddr: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", RaftAddr: "n3", Role: snapshot.MemberVoter},
	}

	nodes := make(map[string]*Node, 3)
	for i, id := range ids {
		fwd := &lateHandler{}
		tr := net.Register(id, fwd)
		for _, peer := range ids {
			if peer != id {
				tr.AddPeer(peer, peer)
			}
		}
		n, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  50 * time.Millisecond,
			ElectionTimeoutMin: 300 * time.Millisecond,
			ElectionTimeoutMax: 600 * time.Millisecond,
			RPCTimeout:         100 * time.Millisecond,
			Seed:               int64(i + 10),
			Clock:              fc,
			Transport:          tr,
			Storage:            NewMemStorage(),
		})
		require.NoError(t, err)
		fwd.set(n)
		nodes[id] = n
	}
	for _, n := range nodes {
		n.Start()
		defer n.Stop()
	}

	// Step fake clock until a leader is elected, yielding briefly after each
	// simulated tick so async RPC goroutines complete before advancing time again.
	var leader string
	for range 40 {
		fc.Advance(50 * time.Millisecond)
		time.Sleep(5 * time.Millisecond)
		for _, id := range ids {
			st, err := nodes[id].Status(context.Background())
			if err == nil && st.Role == RoleLeader {
				leader = id
				break
			}
		}
		if leader != "" {
			break
		}
	}
	require.NotEmpty(t, leader)

	// Isolate the leader and advance FakeClock past ElectionTimeoutMin.
	net.Isolate(leader)
	for range 15 {
		fc.Advance(50 * time.Millisecond)
		time.Sleep(5 * time.Millisecond)
		st, err := nodes[leader].Status(context.Background())
		require.NoError(t, err)
		if st.Role == RoleFollower {
			return
		}
	}
	st, err := nodes[leader].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, RoleFollower, st.Role)
}

func TestElectionRestrictionSection541(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	// Majority {n1, n2} holds a committed entry in term 3 (idx=1, term=3).
	// n3 has a longer log in an older term (idx=1..2, term=2).
	// Per Raft §5.4.1, n3 can never win an election even though its log is longer.
	s1 := NewMemStorage()
	require.NoError(t, s1.AppendEntries([]wal.Entry{{Index: 1, Term: 3}}))

	s2 := NewMemStorage()
	require.NoError(t, s2.AppendEntries([]wal.Entry{{Index: 1, Term: 3}}))

	s3 := NewMemStorage()
	require.NoError(t, s3.AppendEntries([]wal.Entry{{Index: 1, Term: 2}, {Index: 2, Term: 2}}))

	ids := []string{"n1", "n2", "n3"}
	c := buildSimCluster(t, ids, seed, map[string]Storage{"n1": s1, "n2": s2, "n3": s3})
	c.startAll()

	leader, _ := c.waitForSingleLeader(t, ids)
	require.Contains(t, []string{"n1", "n2"}, leader)

	// Direct §5.4.1 unit checks for both branches (higher term, and same term + longer log).
	st := NewMemStorage()
	require.NoError(t, st.AppendEntries([]wal.Entry{
		{Index: 1, Term: 3},
		{Index: 2, Term: 3},
	}))
	net := transport.NewSimNet(1, nil)
	defer net.Close()
	node, err := NewNode(Config{
		ID:        "n1",
		Peers:     []snapshot.Member{{ID: "n1", Role: snapshot.MemberVoter}, {ID: "n2", Role: snapshot.MemberVoter}},
		Clock:     clock.NewFake(time.Unix(1, 0)),
		Transport: net.Register("n1", nil),
		Storage:   st,
	})
	require.NoError(t, err)
	node.Start()
	defer node.Stop()

	// Longer log with older term (idx=10, term=2) -> rejected.
	r1, err := node.HandleRequestVote(context.Background(), &raftkvv1.RequestVoteRequest{
		Term: 4, CandidateId: "n2", LastLogIndex: 10, LastLogTerm: 2,
	})
	require.NoError(t, err)
	require.False(t, r1.GetVoteGranted())

	// Same term (3) but shorter log (idx=1) -> rejected.
	r2, err := node.HandleRequestVote(context.Background(), &raftkvv1.RequestVoteRequest{
		Term: 4, CandidateId: "n2", LastLogIndex: 1, LastLogTerm: 3,
	})
	require.NoError(t, err)
	require.False(t, r2.GetVoteGranted())

	// Same term (3) and equal log (idx=2) -> granted.
	r3, err := node.HandleRequestVote(context.Background(), &raftkvv1.RequestVoteRequest{
		Term: 4, CandidateId: "n2", LastLogIndex: 2, LastLogTerm: 3,
	})
	require.NoError(t, err)
	require.True(t, r3.GetVoteGranted())
}

func TestHardStatePersistedBeforeReplyAndAcrossRestart(t *testing.T) {
	t.Parallel()

	// Part 1: Verify Storage.SaveHardState failsafe — if SaveHardState is hooked,
	// we observe votedFor/term persisted BEFORE HandleRequestVote returns.
	dir := t.TempDir()
	w, recState, err := wal.Open(wal.Options{Dir: filepath.Join(dir, "wal"), SyncPolicy: wal.SyncAlways})
	require.NoError(t, err)
	snaps, err := snapshot.NewStore(filepath.Join(dir, "snap"), 2, nil)
	require.NoError(t, err)
	ws, err := NewWALStorage(w, recState, snaps)
	require.NoError(t, err)

	members := []snapshot.Member{
		{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", RaftAddr: "n2", Role: snapshot.MemberVoter},
	}
	net := transport.NewSimNet(1, nil)
	defer net.Close()

	n1, err := NewNode(Config{
		ID:        "n1",
		Peers:     members,
		Clock:     clock.NewFake(time.Unix(1, 0)),
		Transport: net.Register("n1", nil),
		Storage:   ws,
	})
	require.NoError(t, err)
	n1.Start()

	resp, err := n1.HandleRequestVote(context.Background(), &raftkvv1.RequestVoteRequest{
		Term:        4,
		CandidateId: "n2",
	})
	require.NoError(t, err)
	require.True(t, resp.GetVoteGranted())
	require.Equal(t, uint64(4), resp.GetTerm())

	n1.Stop()
	require.NoError(t, ws.Close())

	// Reopen WAL from disk and confirm term=4, votedFor="n2" survived restart.
	w2, rec2, err := wal.Open(wal.Options{Dir: filepath.Join(dir, "wal"), SyncPolicy: wal.SyncAlways})
	require.NoError(t, err)
	snaps2, err := snapshot.NewStore(filepath.Join(dir, "snap"), 2, nil)
	require.NoError(t, err)
	ws2, err := NewWALStorage(w2, rec2, snaps2)
	require.NoError(t, err)

	n1Reborn, err := NewNode(Config{
		ID:        "n1",
		Peers:     members,
		Clock:     clock.NewFake(time.Unix(1, 0)),
		Transport: net.Register("n1", nil),
		Storage:   ws2,
	})
	require.NoError(t, err)
	n1Reborn.Start()
	defer func() {
		n1Reborn.Stop()
		require.NoError(t, ws2.Close())
	}()

	st, err := n1Reborn.Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(4), st.Term)
	require.Equal(t, "n2", st.VotedFor)

	// In term 4, n1 MUST NOT vote for a different candidate n3 (already voted for n2).
	resp2, err := n1Reborn.HandleRequestVote(context.Background(), &raftkvv1.RequestVoteRequest{
		Term:        4,
		CandidateId: "n3",
	})
	require.NoError(t, err)
	require.False(t, resp2.GetVoteGranted())

	// Also verify SaveHardState invocation order on MemStorage hook.
	ms := NewMemStorage()
	persistedBeforeReply := false
	ms.SetSaveHardStateHook(func(hs wal.HardState) error {
		if hs.Term == 7 && hs.VotedFor == "n2" {
			persistedBeforeReply = true
		}
		return nil
	})
	nHook, err := NewNode(Config{
		ID:        "n1",
		Peers:     members,
		Clock:     clock.NewFake(time.Unix(1, 0)),
		Transport: net.Register("hook", nil),
		Storage:   ms,
	})
	require.NoError(t, err)
	nHook.Start()
	defer nHook.Stop()

	resp3, err := nHook.HandleRequestVote(context.Background(), &raftkvv1.RequestVoteRequest{
		Term:        7,
		CandidateId: "n2",
	})
	require.NoError(t, err)
	require.True(t, resp3.GetVoteGranted())
	require.True(t, persistedBeforeReply)

	// Storage failures during HardState persistence must fail-stop the node
	// rather than returning a vote or continuing with unpersisted state.
	ms.SetSaveHardStateHook(func(wal.HardState) error { return errors.New("disk err") })
	resp4, err := nHook.HandleRequestVote(context.Background(), &raftkvv1.RequestVoteRequest{
		Term:        8,
		CandidateId: "n2",
	})
	require.ErrorIs(t, err, ErrStorageFailure)
	require.Nil(t, resp4)
	require.ErrorIs(t, nHook.FatalError(), ErrStorageFailure)

	_, err = nHook.Status(context.Background())
	require.ErrorIs(t, err, ErrStorageFailure)

	// AppendEntries storage failure on leader fail-stops without panics or leaks.
	msAppend := NewMemStorage()
	netApp := transport.NewSimNet(testSeed(t), clock.NewReal())
	defer netApp.Close()
	trApp := netApp.Register("solo", nil)
	solo, err := NewNode(Config{
		ID:                 "solo",
		Peers:              []snapshot.Member{{ID: "solo", RaftAddr: "solo", Role: snapshot.MemberVoter}},
		HeartbeatInterval:  15 * time.Millisecond,
		ElectionTimeoutMin: 80 * time.Millisecond,
		ElectionTimeoutMax: 160 * time.Millisecond,
		Clock:              clock.NewReal(),
		Transport:          trApp,
		Storage:            msAppend,
	})
	require.NoError(t, err)
	solo.Start()
	defer solo.Stop()

	require.Eventually(t, func() bool {
		stSolo, stErr := solo.Status(context.Background())
		return stErr == nil && stSolo.Role == RoleLeader
	}, 2*time.Second, 10*time.Millisecond)

	msAppend.SetAppendEntriesHook(func([]wal.Entry) error { return errors.New("wal write io error") })
	_, _, propErr := solo.Propose(context.Background(), wal.EntryNormal, []byte("fail-me"))
	require.ErrorIs(t, propErr, ErrStorageFailure)
	require.ErrorIs(t, solo.FatalError(), ErrStorageFailure)
}

func TestRPCAbortAfterStepDownStorageFailure(t *testing.T) {
	t.Parallel()

	members := []snapshot.Member{
		{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", RaftAddr: "n2", Role: snapshot.MemberVoter},
	}

	// Subcase 1: handleRequestVote fail-stops immediately after stepDown on higher term,
	// even when the candidate's log is NOT up to date (would otherwise reply VoteGranted=false).
	t.Run("RequestVote", func(t *testing.T) {
		t.Parallel()
		ms := NewMemStorage()
		require.NoError(t, ms.AppendEntries([]wal.Entry{{Index: 1, Term: 2, Kind: wal.EntryNormal}}))
		net := transport.NewSimNet(testSeed(t), clock.NewFake(time.Unix(1, 0)))
		defer net.Close()

		n, err := NewNode(Config{
			ID:        "n1",
			Peers:     members,
			Clock:     clock.NewFake(time.Unix(1, 0)),
			Transport: net.Register("n1", nil),
			Storage:   ms,
		})
		require.NoError(t, err)
		n.Start()
		defer n.Stop()

		ms.SetSaveHardStateHook(func(wal.HardState) error { return errors.New("hardstate io error") })
		resp, err := n.HandleRequestVote(context.Background(), &raftkvv1.RequestVoteRequest{
			Term:         5,
			CandidateId:  "n2",
			LastLogIndex: 0,
			LastLogTerm:  0,
		})
		require.ErrorIs(t, err, ErrStorageFailure)
		require.Nil(t, resp)
		require.ErrorIs(t, n.FatalError(), ErrStorageFailure)
	})

	// Subcase 2: handleAppendEntries fail-stops immediately after stepDown on higher term.
	t.Run("AppendEntries", func(t *testing.T) {
		t.Parallel()
		ms := NewMemStorage()
		net := transport.NewSimNet(testSeed(t), clock.NewFake(time.Unix(1, 0)))
		defer net.Close()

		n, err := NewNode(Config{
			ID:        "n1",
			Peers:     members,
			Clock:     clock.NewFake(time.Unix(1, 0)),
			Transport: net.Register("n1", nil),
			Storage:   ms,
		})
		require.NoError(t, err)
		n.Start()
		defer n.Stop()

		appendCalled := false
		ms.SetAppendEntriesHook(func([]wal.Entry) error {
			appendCalled = true
			return nil
		})
		ms.SetSaveHardStateHook(func(wal.HardState) error { return errors.New("hardstate io error") })

		resp, err := n.HandleAppendEntries(context.Background(), &raftkvv1.AppendEntriesRequest{
			Term:     5,
			LeaderId: "n2",
			Entries: []*raftkvv1.LogEntry{
				{Index: 1, Term: 5, Kind: raftkvv1.EntryKind_ENTRY_KIND_NORMAL, Data: []byte("x")},
			},
		})
		require.ErrorIs(t, err, ErrStorageFailure)
		require.Nil(t, resp)
		require.ErrorIs(t, n.FatalError(), ErrStorageFailure)
		require.False(t, appendCalled)
	})

	// Subcase 3: handleInstallSnapshot fail-stops immediately after stepDown on higher term.
	t.Run("InstallSnapshot", func(t *testing.T) {
		t.Parallel()
		ms := NewMemStorage()
		net := transport.NewSimNet(testSeed(t), clock.NewFake(time.Unix(1, 0)))
		defer net.Close()

		n, err := NewNode(Config{
			ID:        "n1",
			Peers:     members,
			Clock:     clock.NewFake(time.Unix(1, 0)),
			Transport: net.Register("n1", nil),
			Storage:   ms,
		})
		require.NoError(t, err)
		n.Start()
		defer n.Stop()

		ms.SetSaveHardStateHook(func(wal.HardState) error { return errors.New("hardstate io error") })

		resp, err := n.HandleInstallSnapshot(context.Background(), &raftkvv1.InstallSnapshotRequest{
			Term:              5,
			LeaderId:          "n2",
			LastIncludedIndex: 10,
			LastIncludedTerm:  5,
			Data:              []byte("snap"),
		})
		require.ErrorIs(t, err, ErrStorageFailure)
		require.Nil(t, resp)
		require.ErrorIs(t, n.FatalError(), ErrStorageFailure)
		_, _, hasSnap, loadErr := ms.Load()
		require.NoError(t, loadErr)
		require.False(t, hasSnap)
	})
}
