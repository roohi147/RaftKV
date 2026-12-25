package transport

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/clock"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type mockHandler struct {
	mu           sync.Mutex
	calls        atomic.Int64
	lastSnapshot []byte
	seenOrder    []uint64
}

func (m *mockHandler) HandleRequestVote(_ context.Context, req *raftkvv1.RequestVoteRequest) (*raftkvv1.RequestVoteResponse, error) {
	m.calls.Add(1)
	return &raftkvv1.RequestVoteResponse{Term: req.GetTerm(), VoteGranted: true}, nil
}

func (m *mockHandler) HandlePreVote(_ context.Context, req *raftkvv1.PreVoteRequest) (*raftkvv1.PreVoteResponse, error) {
	m.calls.Add(1)
	return &raftkvv1.PreVoteResponse{Term: req.GetTerm(), VoteGranted: true}, nil
}

func (m *mockHandler) HandleAppendEntries(_ context.Context, req *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error) {
	m.calls.Add(1)
	m.mu.Lock()
	m.seenOrder = append(m.seenOrder, req.GetPrevLogIndex())
	m.mu.Unlock()
	return &raftkvv1.AppendEntriesResponse{Term: req.GetTerm(), Success: true, MatchIndex: req.GetPrevLogIndex()}, nil
}

func (m *mockHandler) HandleInstallSnapshot(_ context.Context, req *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error) {
	m.calls.Add(1)
	m.mu.Lock()
	m.lastSnapshot = append([]byte(nil), req.GetData()...)
	m.mu.Unlock()
	return &raftkvv1.InstallSnapshotResponse{Term: req.GetTerm()}, nil
}

func (m *mockHandler) HandleTimeoutNow(_ context.Context, req *raftkvv1.TimeoutNowRequest) (*raftkvv1.TimeoutNowResponse, error) {
	m.calls.Add(1)
	return &raftkvv1.TimeoutNowResponse{Term: req.GetTerm()}, nil
}

func TestSimNetDropDelayPartitionAndDuplication(t *testing.T) {
	t.Parallel()

	net := NewSimNet(42, nil)
	defer net.Close()

	h1 := &mockHandler{}
	h2 := &mockHandler{}
	h3 := &mockHandler{}

	t1 := net.Register("n1", h1)
	t2 := net.Register("n2", h2)
	t3 := net.Register("n3", h3)
	t1.AddPeer("n2", "")
	t1.AddPeer("n3", "")
	t2.AddPeer("n1", "")
	t3.AddPeer("n1", "")

	ctx := context.Background()

	// Normal delivery across all 5 RPC types.
	rv, err := t1.SendRequestVote(ctx, "n2", &raftkvv1.RequestVoteRequest{Term: 2, CandidateId: "n1"})
	require.NoError(t, err)
	require.True(t, rv.GetVoteGranted())

	pv, err := t1.SendPreVote(ctx, "n2", &raftkvv1.PreVoteRequest{Term: 3, CandidateId: "n1"})
	require.NoError(t, err)
	require.True(t, pv.GetVoteGranted())

	ae, err := t1.SendAppendEntries(ctx, "n2", &raftkvv1.AppendEntriesRequest{Term: 3, LeaderId: "n1", PrevLogIndex: 5})
	require.NoError(t, err)
	require.True(t, ae.GetSuccess())

	is, err := t1.SendInstallSnapshot(ctx, "n2", &raftkvv1.InstallSnapshotRequest{Term: 3, Data: []byte("snap")})
	require.NoError(t, err)
	require.Equal(t, uint64(3), is.GetTerm())

	tn, err := t1.SendTimeoutNow(ctx, "n2", &raftkvv1.TimeoutNowRequest{Term: 3, LeaderId: "n1"})
	require.NoError(t, err)
	require.Equal(t, uint64(3), tn.GetTerm())

	// Symmetric partition blocks both directions, Heal restores.
	net.Partition([]string{"n1"}, []string{"n2", "n3"})
	_, err = t1.SendRequestVote(ctx, "n2", &raftkvv1.RequestVoteRequest{Term: 4})
	require.ErrorIs(t, err, ErrPacketDropped)
	_, err = t3.SendRequestVote(ctx, "n1", &raftkvv1.RequestVoteRequest{Term: 4})
	require.ErrorIs(t, err, ErrPacketDropped)
	net.Heal()

	// Asymmetric partition: n1 -> n2 succeeds at handler, but n2 -> n1 response is dropped.
	beforeCalls := h2.calls.Load()
	net.SetLinkRule("n2", "n1", LinkRule{Disconnected: true})
	_, err = t1.SendAppendEntries(ctx, "n2", &raftkvv1.AppendEntriesRequest{Term: 5})
	require.ErrorIs(t, err, ErrPacketDropped)
	require.Equal(t, beforeCalls+1, h2.calls.Load())
	net.Heal()

	// Duplication rule delivers request twice.
	beforeCalls = h2.calls.Load()
	net.SetLinkRule("n1", "n2", LinkRule{DuplicateRate: 1.0})
	_, err = t1.SendRequestVote(ctx, "n2", &raftkvv1.RequestVoteRequest{Term: 6})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return h2.calls.Load() == beforeCalls+2
	}, time.Second, 5*time.Millisecond)
	net.Heal()

	// Drop rate 1.0 drops packets; Isolate disconnects node completely.
	net.SetDefaultRule(LinkRule{DropRate: 1.0})
	_, err = t1.SendRequestVote(ctx, "n3", &raftkvv1.RequestVoteRequest{Term: 7})
	require.ErrorIs(t, err, ErrPacketDropped)
	net.SetDefaultRule(LinkRule{})
	net.Isolate("n3")
	_, err = t1.SendRequestVote(ctx, "n3", &raftkvv1.RequestVoteRequest{Term: 7})
	require.ErrorIs(t, err, ErrPacketDropped)
	net.Heal()

	stats := net.Stats()
	require.Greater(t, stats.Sent, uint64(0))
	require.Greater(t, stats.Dropped, uint64(0))
	require.GreaterOrEqual(t, stats.Duplicated, uint64(1))
}

func TestSimNetDelayWithFakeClock(t *testing.T) {
	t.Parallel()

	fc := clock.NewFake(time.Unix(100, 0))
	net := NewSimNet(99, fc)
	defer net.Close()

	h2 := &mockHandler{}
	t1 := net.Register("n1", &mockHandler{})
	_ = net.Register("n2", h2)
	t1.AddPeer("n2", "")

	net.SetLinkRule("n1", "n2", LinkRule{
		MinDelay: 50 * time.Millisecond,
		MaxDelay: 50 * time.Millisecond,
	})

	done := make(chan error, 1)
	go func() {
		_, err := t1.SendRequestVote(context.Background(), "n2", &raftkvv1.RequestVoteRequest{Term: 1})
		done <- err
	}()

	require.Eventually(t, func() bool {
		return fc.PendingTimers() == 1
	}, time.Second, time.Millisecond)

	fc.Advance(50 * time.Millisecond)
	require.NoError(t, <-done)
}

func TestGRPCTransportRoundTripAndStreamingSnapshot(t *testing.T) {
	t.Parallel()

	h1 := &mockHandler{}
	h2 := &mockHandler{}

	g1, err := NewGRPC(GRPCOptions{ListenAddr: "127.0.0.1:0", Handler: h1})
	require.NoError(t, err)
	g2, err := NewGRPC(GRPCOptions{ListenAddr: "127.0.0.1:0", Handler: h2})
	require.NoError(t, err)

	require.NoError(t, g1.Start())
	defer func() { require.NoError(t, g1.Stop()) }()
	require.NoError(t, g2.Start())
	defer func() { require.NoError(t, g2.Stop()) }()

	g1.AddPeer("n2", g2.Addr())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rv, err := g1.SendRequestVote(ctx, "n2", &raftkvv1.RequestVoteRequest{Term: 11, CandidateId: "n1"})
	require.NoError(t, err)
	require.True(t, rv.GetVoteGranted())

	pv, err := g1.SendPreVote(ctx, "n2", &raftkvv1.PreVoteRequest{Term: 12, CandidateId: "n1"})
	require.NoError(t, err)
	require.True(t, pv.GetVoteGranted())

	ae, err := g1.SendAppendEntries(ctx, "n2", &raftkvv1.AppendEntriesRequest{Term: 12, LeaderId: "n1", PrevLogIndex: 9})
	require.NoError(t, err)
	require.Equal(t, uint64(9), ae.GetMatchIndex())

	tn, err := g1.SendTimeoutNow(ctx, "n2", &raftkvv1.TimeoutNowRequest{Term: 12, LeaderId: "n1"})
	require.NoError(t, err)
	require.Equal(t, uint64(12), tn.GetTerm())

	// Stream a multi-chunk snapshot (> 2 MiB -> 3 chunks of 1 MiB / remainder).
	largeSnap := make([]byte, 2*InstallSnapshotChunkSize+12345)
	for i := range largeSnap {
		largeSnap[i] = byte(i % 251)
	}
	is, err := g1.SendInstallSnapshot(ctx, "n2", &raftkvv1.InstallSnapshotRequest{
		Term:              12,
		LeaderId:          "n1",
		LastIncludedIndex: 100,
		LastIncludedTerm:  10,
		Data:              largeSnap,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(12), is.GetTerm())

	h2.mu.Lock()
	require.Equal(t, largeSnap, h2.lastSnapshot)
	h2.mu.Unlock()

	g1.RemovePeer("n2")
	_, err = g1.SendRequestVote(ctx, "n2", &raftkvv1.RequestVoteRequest{Term: 13})
	require.ErrorIs(t, err, ErrPeerNotFound)
}

func TestGRPCTransportOversizedSnapshotLogsError(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	h := &mockHandler{}
	g, err := NewGRPC(GRPCOptions{
		ListenAddr: "127.0.0.1:0",
		Handler:    h,
		Logger:     logger,
	})
	require.NoError(t, err)
	g.maxSnapBytes = 1024
	require.NoError(t, g.Start())
	defer func() { require.NoError(t, g.Stop()) }()

	g.AddPeer("self", g.Addr())
	_, err = g.SendInstallSnapshot(context.Background(), "self", &raftkvv1.InstallSnapshotRequest{
		Term:              1,
		LeaderId:          "n1",
		LastIncludedIndex: 10,
		LastIncludedTerm:  1,
		Data:              bytes.Repeat([]byte("A"), 2048),
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "exceeds max")
	require.True(t, strings.Contains(logBuf.String(), "512 MiB stream limit"))
}
