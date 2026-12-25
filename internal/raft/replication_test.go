package raft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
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

type appliedLog struct {
	mu      sync.Mutex
	entries map[uint64]ApplyMsg
	order   []uint64
}

func newAppliedLog() *appliedLog {
	return &appliedLog{
		entries: make(map[uint64]ApplyMsg),
	}
}

func (a *appliedLog) record(msg ApplyMsg) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.entries[msg.CommandIndex] = msg
	a.order = append(a.order, msg.CommandIndex)
}

func (a *appliedLog) get(idx uint64) (ApplyMsg, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	m, ok := a.entries[idx]
	return m, ok
}

func (a *appliedLog) snapshotOrder() []uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]uint64, len(a.order))
	copy(out, a.order)
	return out
}

type repCluster struct {
	net     *transport.SimNet
	nodes   map[string]*Node
	stores  map[string]*MemStorage
	trans   map[string]*transport.SimTransport
	applied map[string]*appliedLog
	applyCh map[string]chan ApplyMsg
	ids     []string
	members []snapshot.Member
	seed    int64

	stopMu  sync.Mutex
	stopped bool
	doneWg  sync.WaitGroup
	stopCh  chan struct{}
}

func buildRepCluster(t *testing.T, ids []string, seed int64, storages map[string]*MemStorage, maxAppendEntries, maxInflight int) *repCluster {
	t.Helper()

	net := transport.NewSimNet(seed, nil)
	members := make([]snapshot.Member, len(ids))
	for i, id := range ids {
		members[i] = snapshot.Member{ID: id, RaftAddr: id, Role: snapshot.MemberVoter}
	}

	c := &repCluster{
		net:     net,
		nodes:   make(map[string]*Node, len(ids)),
		stores:  make(map[string]*MemStorage, len(ids)),
		trans:   make(map[string]*transport.SimTransport, len(ids)),
		applied: make(map[string]*appliedLog, len(ids)),
		applyCh: make(map[string]chan ApplyMsg, len(ids)),
		ids:     append([]string(nil), ids...),
		members: members,
		seed:    seed,
		stopCh:  make(chan struct{}),
	}

	for idx, id := range ids {
		var st *MemStorage
		if storages != nil && storages[id] != nil {
			st = storages[id]
		} else {
			st = NewMemStorage()
		}
		c.stores[id] = st
		c.applied[id] = newAppliedLog()
		ch := make(chan ApplyMsg, 512)
		c.applyCh[id] = ch

		c.startApplyCollector(id, ch)
		c.createNode(t, idx, id, st, ch, maxAppendEntries, maxInflight)
	}

	t.Cleanup(func() {
		c.closeAll()
	})
	return c
}

func (c *repCluster) startApplyCollector(id string, ch chan ApplyMsg) {
	c.doneWg.Add(1)
	go func() {
		defer c.doneWg.Done()
		for {
			select {
			case msg := <-ch:
				c.applied[id].record(msg)
			case <-c.stopCh:
				return
			}
		}
	}()
}

func (c *repCluster) createNode(t *testing.T, idx int, id string, st *MemStorage, ch chan ApplyMsg, maxAppendEntries, maxInflight int) {
	t.Helper()
	fwd := &lateHandler{}
	tr := c.net.Register(id, fwd)
	for _, peer := range c.ids {
		if peer != id {
			tr.AddPeer(peer, peer)
		}
	}
	c.trans[id] = tr

	n, err := NewNode(Config{
		ID:                 id,
		Peers:              c.members,
		HeartbeatInterval:  12 * time.Millisecond,
		ElectionTimeoutMin: 65 * time.Millisecond,
		ElectionTimeoutMax: 130 * time.Millisecond,
		RPCTimeout:         35 * time.Millisecond,
		MaxAppendEntries:   maxAppendEntries,
		MaxInflightAppends: maxInflight,
		Seed:               c.seed + int64(idx+1)*37,
		Clock:              clock.NewReal(),
		Transport:          tr,
		Storage:            st,
		ApplyCh:            ch,
	})
	require.NoError(t, err)
	fwd.set(n)
	c.nodes[id] = n
}

func (c *repCluster) startAll() {
	for _, id := range c.ids {
		c.nodes[id].Start()
	}
}

func (c *repCluster) restartNode(t *testing.T, idx int, id string) {
	t.Helper()
	c.nodes[id].Stop()
	c.createNode(t, idx, id, c.stores[id], c.applyCh[id], 0, 0)
	c.nodes[id].Start()
}

func (c *repCluster) closeAll() {
	c.stopMu.Lock()
	if c.stopped {
		c.stopMu.Unlock()
		return
	}
	c.stopped = true
	c.stopMu.Unlock()

	for _, id := range c.ids {
		c.nodes[id].Stop()
	}
	c.net.Close()
	close(c.stopCh)
	c.doneWg.Wait()
}

func (c *repCluster) waitLeader(t *testing.T, subset []string) (string, uint64) {
	t.Helper()
	var lid string
	var lterm uint64
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		count := 0
		var foundID string
		var foundTerm uint64
		for _, id := range subset {
			st, err := c.nodes[id].Status(ctx)
			if err != nil {
				continue
			}
			if st.Role == RoleLeader {
				count++
				foundID = st.ID
				foundTerm = st.Term
			}
		}
		if count != 1 {
			return false
		}
		lid = foundID
		lterm = foundTerm
		return true
	}, 4*time.Second, 10*time.Millisecond)
	return lid, lterm
}

func (c *repCluster) proposeUntilSuccess(t *testing.T, data []byte) (uint64, uint64) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			idx, term, err := c.nodes[id].Propose(ctx, wal.EntryNormal, data)
			cancel()
			if err == nil {
				return idx, term
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("failed to propose %q within timeout", string(data))
	return 0, 0
}

func (c *repCluster) waitAppliedOnAll(t *testing.T, subset []string, idx uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, id := range subset {
			if _, ok := c.applied[id].get(idx); !ok {
				return false
			}
		}
		return true
	}, 4*time.Second, 10*time.Millisecond)
}

func TestBasicAgreement(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 0, 0)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)

	// Followers reject proposals with ErrNotLeader.
	for _, id := range ids {
		if id != leader {
			_, _, err := c.nodes[id].Propose(context.Background(), wal.EntryNormal, []byte("x"))
			require.ErrorIs(t, err, ErrNotLeader)
		}
	}

	var lastIdx uint64
	for i := range 10 {
		cmd := []byte(fmt.Sprintf("put:k%d=v%d", i, i))
		idx, _, err := c.nodes[leader].Propose(context.Background(), wal.EntryNormal, cmd)
		require.NoError(t, err)
		lastIdx = idx
	}

	c.waitAppliedOnAll(t, ids, lastIdx)

	// All nodes must apply exact same commands in strictly increasing index order.
	baseOrder := c.applied[ids[0]].snapshotOrder()
	for i := 1; i < len(baseOrder); i++ {
		require.Equal(t, baseOrder[i-1]+1, baseOrder[i])
	}
	for _, id := range ids[1:] {
		for _, idx := range baseOrder {
			m0, ok0 := c.applied[ids[0]].get(idx)
			mi, oki := c.applied[id].get(idx)
			require.True(t, ok0 && oki)
			require.Equal(t, m0.CommandKind, mi.CommandKind)
			require.Equal(t, m0.CommandTerm, mi.CommandTerm)
			require.Equal(t, m0.Command, mi.Command)
		}
	}
}

func TestAgreementDespiteFollowerFailure(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 0, 0)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)
	var follower string
	for _, id := range ids {
		if id != leader {
			follower = id
			break
		}
	}

	// Disconnect one follower; majority (2/3) still commits.
	c.net.Isolate(follower)
	var idx uint64
	for i := range 5 {
		idx, _ = c.proposeUntilSuccess(t, []byte(fmt.Sprintf("cmd-%d", i)))
	}
	var healthy []string
	for _, id := range ids {
		if id != follower {
			healthy = append(healthy, id)
		}
	}
	c.waitAppliedOnAll(t, healthy, idx)

	// Reconnect follower and verify it catches up to all committed entries.
	c.net.Heal()
	c.waitAppliedOnAll(t, ids, idx)
}

func TestNoCommitWithoutQuorum(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 0, 0)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)

	// Partition leader from both followers so quorum is lost.
	c.net.Isolate(leader)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	_, _, err := c.nodes[leader].Propose(ctx, wal.EntryNormal, []byte("must-not-commit"))
	cancel()
	require.Error(t, err)

	// Heal network and ensure cluster converges and commits new proposals.
	c.net.Heal()
	idx, _ := c.proposeUntilSuccess(t, []byte("after-heal"))
	c.waitAppliedOnAll(t, ids, idx)
}

func TestConcurrentProposals(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	// Small batch & pipeline limits exercise multi-batch pipelined replication.
	c := buildRepCluster(t, ids, seed, nil, 4, 8)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)

	const total = 30
	var wg sync.WaitGroup
	wg.Add(total)
	indices := make([]uint64, total)
	for i := range total {
		go func(k int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			idx, _, err := c.nodes[leader].Propose(ctx, wal.EntryNormal, []byte(fmt.Sprintf("k-%02d", k)))
			require.NoError(t, err)
			indices[k] = idx
		}(i)
	}
	wg.Wait()

	var maxIdx uint64
	for _, idx := range indices {
		if idx > maxIdx {
			maxIdx = idx
		}
	}
	c.waitAppliedOnAll(t, ids, maxIdx)

	for i := range total {
		m0, ok := c.applied[ids[0]].get(indices[i])
		require.True(t, ok)
		require.Equal(t, []byte(fmt.Sprintf("k-%02d", i)), m0.Command)
		for _, id := range ids[1:] {
			mi, oki := c.applied[id].get(indices[i])
			require.True(t, oki)
			require.Equal(t, m0.Command, mi.Command)
		}
	}
}

func TestRejoinOfOldLeaderWithUncommittedDivergence(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 0, 0)
	c.startAll()

	leader1, term1 := c.waitLeader(t, ids)
	idx0, _ := c.proposeUntilSuccess(t, []byte("agreed-before-split"))
	c.waitAppliedOnAll(t, ids, idx0)

	// Isolate old leader BEFORE CheckQuorum fires, and submit an uncommitted proposal to it.
	c.net.Isolate(leader1)
	lostCh := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _, err := c.nodes[leader1].Propose(ctx, wal.EntryNormal, []byte("uncommitted-old-leader"))
		lostCh <- err
	}()

	var others []string
	for _, id := range ids {
		if id != leader1 {
			others = append(others, id)
		}
	}
	leader2, term2 := c.waitLeader(t, others)
	require.NotEqual(t, leader1, leader2)
	require.Greater(t, term2, term1)

	// Commit new entries on the new majority.
	var lastIdx uint64
	for i := range 3 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		idx, _, err := c.nodes[leader2].Propose(ctx, wal.EntryNormal, []byte(fmt.Sprintf("new-leader-%d", i)))
		cancel()
		require.NoError(t, err)
		lastIdx = idx
	}
	c.waitAppliedOnAll(t, others, lastIdx)

	// Wait for old leader's Propose to fail via CheckQuorum / stepDown.
	require.Error(t, <-lostCh)

	// Heal old leader; it must truncate its uncommitted entry and match leader2.
	c.net.Heal()
	c.waitAppliedOnAll(t, ids, lastIdx)

	for idx := uint64(1); idx <= lastIdx; idx++ {
		mL, okL := c.applied[leader2].get(idx)
		mO, okO := c.applied[leader1].get(idx)
		require.True(t, okL && okO)
		require.Equal(t, mL.CommandTerm, mO.CommandTerm)
		require.Equal(t, mL.Command, mO.Command)
	}
}

func TestFastBacktrackingLongDivergentLogs(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	// Pre-seed n1 and n2 with 20 valid committed entries in term 2,
	// while n3 has 300 stale divergent entries in term 1 after index 5.
	s1 := NewMemStorage()
	s2 := NewMemStorage()
	s3 := NewMemStorage()

	var base, leaderExtra, divergent []wal.Entry
	for i := uint64(1); i <= 5; i++ {
		base = append(base, wal.Entry{Index: i, Term: 1, Kind: wal.EntryNormal, Data: []byte("shared")})
	}
	for i := uint64(6); i <= 25; i++ {
		leaderExtra = append(leaderExtra, wal.Entry{Index: i, Term: 2, Kind: wal.EntryNormal, Data: []byte(fmt.Sprintf("good-%d", i))})
	}
	for i := uint64(6); i <= 305; i++ {
		divergent = append(divergent, wal.Entry{Index: i, Term: 1, Kind: wal.EntryNormal, Data: []byte("stale-divergent")})
	}

	require.NoError(t, s1.SaveHardState(wal.HardState{Term: 2}))
	require.NoError(t, s1.AppendEntries(append(append([]wal.Entry(nil), base...), leaderExtra...)))
	require.NoError(t, s2.SaveHardState(wal.HardState{Term: 2}))
	require.NoError(t, s2.AppendEntries(append(append([]wal.Entry(nil), base...), leaderExtra...)))
	require.NoError(t, s3.SaveHardState(wal.HardState{Term: 1}))
	require.NoError(t, s3.AppendEntries(append(append([]wal.Entry(nil), base...), divergent...)))

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, map[string]*MemStorage{"n1": s1, "n2": s2, "n3": s3}, 64, 16)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)
	require.Contains(t, []string{"n1", "n2"}, leader)

	idx, _ := c.proposeUntilSuccess(t, []byte("converged"))
	c.waitAppliedOnAll(t, ids, idx)

	// Fast backtracking across 300 entries of term 1 should finish in very few RPCs
	// (much less than 300!).
	stats := c.net.Stats()
	require.Less(t, stats.Sent, uint64(120))

	// Verify n3 truncated all 300 stale entries and matches leader's log identically.
	for i := uint64(1); i <= idx; i++ {
		ml, okL := c.applied[leader].get(i)
		m3, ok3 := c.applied["n3"].get(i)
		require.True(t, okL && ok3)
		require.Equal(t, ml.Command, m3.Command)
		require.Equal(t, ml.CommandTerm, m3.CommandTerm)
	}
}

func TestFigure8Unreliable(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	// Part A: Deterministic Figure 8 rule unit check (§5.4.2):
	// A leader in term 4 MUST NOT commit an entry from term 2 even if replicated to
	// a majority, until an entry from term 4 is replicated to a majority.
	t.Run("no direct commit of previous-term entry", func(t *testing.T) {
		t.Parallel()
		st := NewMemStorage()
		require.NoError(t, st.AppendEntries([]wal.Entry{
			{Index: 1, Term: 2, Kind: wal.EntryNormal, Data: []byte("old-term")},
			{Index: 2, Term: 4, Kind: wal.EntryNoOp},
		}))
		net := transport.NewSimNet(1, nil)
		defer net.Close()
		fc := clock.NewFake(time.Unix(1, 0))
		members := []snapshot.Member{
			{ID: "n1", Role: snapshot.MemberVoter},
			{ID: "n2", Role: snapshot.MemberVoter},
			{ID: "n3", Role: snapshot.MemberVoter},
		}
		n, err := NewNode(Config{
			ID:        "n1",
			Peers:     members,
			Clock:     fc,
			Transport: net.Register("n1", nil),
			Storage:   st,
		})
		require.NoError(t, err)

		// Drive event-loop state directly before Start() to isolate Figure 8 commit rule.
		n.role = RoleLeader
		n.currentTerm = 4
		n.matchIndex["n2"] = 1
		n.advanceCommitIndex()
		require.Equal(t, uint64(0), n.commitIndex, "must not commit previous-term entry directly by counting")

		n.matchIndex["n2"] = 2
		n.advanceCommitIndex()
		require.Equal(t, uint64(2), n.commitIndex, "committing current-term entry indirectly commits index 1")
		n.electionTimer.Stop()
		n.heartbeatTimer.Stop()
	})

	// Part B: 5-node unreliable network chaos with drops, delays, reordering,
	// duplication, and node restarts.
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	c := buildRepCluster(t, ids, seed, nil, 16, 8)
	c.startAll()

	rng := rand.New(rand.NewPCG(uint64(seed), uint64(seed)^0x5555555555555555)) //nolint:gosec // deterministic chaos test PRNG

	c.net.SetDefaultRule(transport.LinkRule{
		DropRate:      0.12,
		MinDelay:      1 * time.Millisecond,
		MaxDelay:      12 * time.Millisecond,
		ReorderRate:   0.20,
		ReorderDelay:  15 * time.Millisecond,
		DuplicateRate: 0.10,
	})

	type acked struct {
		idx  uint64
		term uint64
		cmd  []byte
	}
	var committedAcked []acked

	for round := range 12 {
		leader, _ := c.waitLeader(t, ids)
		cmd := []byte(fmt.Sprintf("fig8-%02d", round))
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		idx, term, err := c.nodes[leader].Propose(ctx, wal.EntryNormal, cmd)
		cancel()
		if err == nil {
			committedAcked = append(committedAcked, acked{idx: idx, term: term, cmd: cmd})
		}

		// Disrupt a random node (partition or restart) in half the rounds.
		victimIdx := rng.IntN(len(ids))
		victim := ids[victimIdx]
		switch round % 3 {
		case 0:
			c.net.Isolate(victim)
			time.Sleep(40 * time.Millisecond)
			c.net.Heal()
		case 1:
			c.restartNode(t, victimIdx, victim)
		default:
			time.Sleep(30 * time.Millisecond)
		}
	}

	// Heal network and remove fault injection so all nodes converge and apply.
	c.net.SetDefaultRule(transport.LinkRule{})
	c.net.Heal()

	finalIdx, _ := c.proposeUntilSuccess(t, []byte("fig8-final"))
	c.waitAppliedOnAll(t, ids, finalIdx)

	// Verify State Machine Safety: every node applied identical entries at every index [1..finalIdx].
	for idx := uint64(1); idx <= finalIdx; idx++ {
		ref, ok := c.applied[ids[0]].get(idx)
		require.True(t, ok, "missing index %d on %s", idx, ids[0])
		for _, id := range ids[1:] {
			got, oki := c.applied[id].get(idx)
			require.True(t, oki, "missing index %d on %s", idx, id)
			require.Equal(t, ref.CommandTerm, got.CommandTerm)
			require.Equal(t, ref.CommandKind, got.CommandKind)
			require.Equal(t, ref.Command, got.Command)
		}
	}

	// Every acknowledged Propose must exist at its exact committed index & term.
	for _, a := range committedAcked {
		got, ok := c.applied[ids[0]].get(a.idx)
		require.True(t, ok)
		require.Equal(t, a.term, got.CommandTerm)
		require.Equal(t, a.cmd, got.Command)
	}
}

func TestBuildAppendBatchLimits(t *testing.T) {
	t.Parallel()

	net := transport.NewSimNet(1, clock.NewFake(time.Unix(100, 0)))
	defer net.Close()

	makeNode := func(maxCount, maxBytes int, entries []wal.Entry) *Node {
		ms := NewMemStorage()
		require.NoError(t, ms.AppendEntries(entries))
		n, err := NewNode(Config{
			ID:               "n1",
			Peers:            []snapshot.Member{{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter}},
			Clock:            clock.NewFake(time.Unix(100, 0)),
			Transport:        net.Register("n1-"+fmt.Sprint(maxCount, maxBytes), nil),
			Storage:          ms,
			MaxAppendEntries: maxCount,
			MaxAppendBytes:   maxBytes,
		})
		require.NoError(t, err)
		return n
	}

	// 1. Count limit stops batch before byte limit.
	smallEntries := make([]wal.Entry, 5)
	for i := range smallEntries {
		smallEntries[i] = wal.Entry{Index: uint64(i + 1), Term: 1, Kind: wal.EntryNormal, Data: bytes.Repeat([]byte("a"), 16)}
	}
	nCount := makeNode(3, 1024*1024, smallEntries)
	batch, endIdx := nCount.buildAppendBatch(1, 5)
	require.Len(t, batch, 3)
	require.Equal(t, uint64(3), endIdx)

	// 2. Byte limit stops batch before count limit.
	medEntries := make([]wal.Entry, 6)
	for i := range medEntries {
		medEntries[i] = wal.Entry{Index: uint64(i + 1), Term: 1, Kind: wal.EntryNormal, Data: bytes.Repeat([]byte("b"), 100)}
	}
	nBytes := makeNode(100, 350, medEntries)
	batch2, endIdx2 := nBytes.buildAppendBatch(1, 6)
	require.GreaterOrEqual(t, len(batch2), 2)
	require.Less(t, len(batch2), 6)
	require.Equal(t, uint64(len(batch2)), endIdx2)

	// 3. Single oversized entry is still included alone, never grouped with neighbors.
	oversized := []wal.Entry{
		{Index: 1, Term: 1, Kind: wal.EntryNormal, Data: bytes.Repeat([]byte("x"), 50)},
		{Index: 2, Term: 1, Kind: wal.EntryNormal, Data: bytes.Repeat([]byte("y"), 500)},
		{Index: 3, Term: 1, Kind: wal.EntryNormal, Data: bytes.Repeat([]byte("z"), 50)},
	}
	nOver := makeNode(100, 120, oversized)
	b1, e1 := nOver.buildAppendBatch(1, 3)
	require.Len(t, b1, 1)
	require.Equal(t, uint64(1), e1)

	b2, e2 := nOver.buildAppendBatch(2, 3)
	require.Len(t, b2, 1)
	require.Equal(t, uint64(2), e2)
	require.Len(t, b2[0].GetData(), 500)
}

type deadlineRecordingTransport struct {
	transport.Transport
	mu        sync.Mutex
	deadlines []time.Duration
	entriesN  []int
	failNext  bool
}

func (d *deadlineRecordingTransport) SendAppendEntries(ctx context.Context, peerID string, req *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error) {
	if dl, ok := ctx.Deadline(); ok {
		d.mu.Lock()
		d.deadlines = append(d.deadlines, time.Until(dl))
		d.entriesN = append(d.entriesN, len(req.GetEntries()))
		fail := d.failNext
		d.mu.Unlock()
		if fail {
			return nil, errors.New("mock rpc failure")
		}
	}
	return d.Transport.SendAppendEntries(ctx, peerID, req)
}

func TestAppendTimeoutsAndFailureWarning(t *testing.T) {
	t.Parallel()

	fc := clock.NewFake(time.Unix(1000, 0))
	net := transport.NewSimNet(42, fc)
	defer net.Close()

	baseTr := net.Register("n1", nil)
	baseTr.AddPeer("n2", "n2")
	recTr := &deadlineRecordingTransport{Transport: baseTr, failNext: true}

	var logBuf bytes.Buffer
	var logMu sync.Mutex
	syncBuf := &syncWriter{mu: &logMu, buf: &logBuf}
	logger := slog.New(slog.NewJSONHandler(syncBuf, nil))

	n, err := NewNode(Config{
		ID:                 "n1",
		Peers:              []snapshot.Member{{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter}, {ID: "n2", RaftAddr: "n2", Role: snapshot.MemberVoter}},
		HeartbeatInterval:  20 * time.Millisecond,
		ElectionTimeoutMin: 200 * time.Millisecond,
		ElectionTimeoutMax: 400 * time.Millisecond,
		RPCTimeout:         80 * time.Millisecond,
		AppendTimeout:      900 * time.Millisecond,
		Clock:              fc,
		Transport:          recTr,
		Storage:            NewMemStorage(),
		Logger:             logger,
	})
	require.NoError(t, err)

	// Run sendAppendEntriesAsync directly for heartbeat vs entry batch timeouts.
	n.sendAppendEntriesAsync("n2", 1, 0, 0, &raftkvv1.AppendEntriesRequest{Term: 1, LeaderId: "n1"})
	n.sendAppendEntriesAsync("n2", 1, 0, 1, &raftkvv1.AppendEntriesRequest{
		Term:     1,
		LeaderId: "n1",
		Entries:  []*raftkvv1.LogEntry{{Index: 1, Term: 1, Kind: raftkvv1.EntryKind_ENTRY_KIND_NORMAL, Data: []byte("k")}},
	})
	n.rpcWg.Wait()

	recTr.mu.Lock()
	require.Len(t, recTr.deadlines, 2)
	for i, cnt := range recTr.entriesN {
		if cnt == 0 {
			require.LessOrEqual(t, recTr.deadlines[i], 150*time.Millisecond)
		} else {
			require.Greater(t, recTr.deadlines[i], 500*time.Millisecond)
		}
	}
	recTr.mu.Unlock()

	// Verify rate-limited warning logs on repeated peer append failures.
	n.role = RoleLeader
	n.currentTerm = 1
	n.nextIndex["n2"] = 10
	n.matchIndex["n2"] = 5

	errMsg := aeRespMsg{peerID: "n2", reqTerm: 1, prevLogIndex: 5, err: errors.New("rpc timeout")}
	n.handleAppendEntriesResp(errMsg) // failure 1: no warn yet
	logMu.Lock()
	require.Equal(t, 0, strings.Count(logBuf.String(), "peer AppendEntries failing repeatedly"))
	logMu.Unlock()

	n.handleAppendEntriesResp(errMsg) // failure 2: logs warning
	logMu.Lock()
	require.Equal(t, 1, strings.Count(logBuf.String(), "peer AppendEntries failing repeatedly"))
	logMu.Unlock()

	fc.Advance(500 * time.Millisecond)
	n.handleAppendEntriesResp(errMsg) // rate-limited within 2s
	logMu.Lock()
	require.Equal(t, 1, strings.Count(logBuf.String(), "peer AppendEntries failing repeatedly"))
	logMu.Unlock()

	fc.Advance(2 * time.Second)
	n.handleAppendEntriesResp(errMsg) // logs again after interval
	logMu.Lock()
	require.Equal(t, 2, strings.Count(logBuf.String(), "peer AppendEntries failing repeatedly"))
	logMu.Unlock()
}

type syncWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}
