package client

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type stubKVServer struct {
	raftkvv1.UnimplementedKVServiceServer
	raftkvv1.UnimplementedAdminServiceServer

	nodeID     string
	leaderAddr string
	isLeader   bool
	putCalls   atomic.Int32
	lastCID    string
	lastSeq    uint64
}

func (s *stubKVServer) Put(_ context.Context, req *raftkvv1.PutRequest) (*raftkvv1.PutResponse, error) {
	s.putCalls.Add(1)
	if !s.isLeader {
		st := status.New(codes.FailedPrecondition, "not leader")
		det, err := st.WithDetails(&raftkvv1.LeaderHint{
			LeaderId:         "n2",
			LeaderClientAddr: s.leaderAddr,
		})
		if err == nil {
			return nil, det.Err()
		}
		return nil, st.Err()
	}
	dedup := s.lastCID == req.GetClientId() && s.lastSeq == req.GetSeq()
	if s.lastCID == req.GetClientId() && req.GetSeq() < s.lastSeq {
		return nil, status.Error(codes.FailedPrecondition, "stale client sequence number")
	}
	s.lastCID = req.GetClientId()
	s.lastSeq = req.GetSeq()
	return &raftkvv1.PutResponse{Deduplicated: dedup}, nil
}

func (s *stubKVServer) Status(_ context.Context, _ *raftkvv1.StatusRequest) (*raftkvv1.StatusResponse, error) {
	role := "follower"
	if s.isLeader {
		role = "leader"
	}
	nid := s.nodeID
	if nid == "" {
		nid = "n"
	}
	return &raftkvv1.StatusResponse{
		NodeId:           nid,
		Role:             role,
		LeaderId:         "n2",
		LeaderClientAddr: s.leaderAddr,
	}, nil
}

func startStubServer(t *testing.T, srv *stubKVServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	gs := grpc.NewServer()
	raftkvv1.RegisterKVServiceServer(gs, srv)
	raftkvv1.RegisterAdminServiceServer(gs, srv)
	go func() {
		if srvErr := gs.Serve(lis); srvErr != nil {
			return
		}
	}()
	t.Cleanup(func() { gs.Stop() })
	return lis.Addr().String()
}

func TestClientValidationAndBackoff(t *testing.T) {
	t.Parallel()

	_, err := New(Options{})
	require.ErrorIs(t, err, ErrNoSeeds)

	c, err := New(Options{
		Addrs:       []string{"127.0.0.1:19999"},
		BaseBackoff: 10 * time.Millisecond,
		MaxBackoff:  80 * time.Millisecond,
		SeedRand:    12345,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	require.NotEmpty(t, c.ClientID())

	for attempt := range 10 {
		d := c.fullJitterBackoff(attempt)
		require.GreaterOrEqual(t, d, time.Duration(0))
		require.LessOrEqual(t, d, 80*time.Millisecond)
	}
}

func TestClientFollowsLeaderHintAndReusesSessionSeq(t *testing.T) {
	t.Parallel()

	leaderSrv := &stubKVServer{isLeader: true}
	leaderAddr := startStubServer(t, leaderSrv)
	leaderSrv.leaderAddr = leaderAddr

	followerSrv := &stubKVServer{isLeader: false, leaderAddr: leaderAddr}
	followerAddr := startStubServer(t, followerSrv)

	c, err := New(Options{
		Addrs:       []string{followerAddr, leaderAddr},
		BaseBackoff: 5 * time.Millisecond,
		MaxBackoff:  20 * time.Millisecond,
		MaxAttempts: 5,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	dedup, err := c.Put(context.Background(), "k1", []byte("v1"))
	require.NoError(t, err)
	require.False(t, dedup)
	require.Equal(t, leaderAddr, c.LeaderAddr())
	require.Equal(t, int32(1), followerSrv.putCalls.Load())
	require.Equal(t, int32(1), leaderSrv.putCalls.Load())

	// Second call goes directly to cached leader without hitting follower again.
	_, err = c.Put(context.Background(), "k2", []byte("v2"))
	require.NoError(t, err)
	require.Equal(t, int32(1), followerSrv.putCalls.Load())
	require.Equal(t, int32(2), leaderSrv.putCalls.Load())
}

type strictSeqStub struct {
	raftkvv1.UnimplementedKVServiceServer
	raftkvv1.UnimplementedAdminServiceServer

	mu      sync.Mutex
	lastSeq uint64
}

func (s *strictSeqStub) Put(_ context.Context, req *raftkvv1.PutRequest) (*raftkvv1.PutResponse, error) {
	// Artificial jitter would reorder concurrent writes unless Client serializes them.
	time.Sleep(time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.GetSeq() < s.lastSeq {
		return nil, status.Error(codes.FailedPrecondition, "stale client sequence number")
	}
	dedup := req.GetSeq() == s.lastSeq
	s.lastSeq = req.GetSeq()
	return &raftkvv1.PutResponse{Deduplicated: dedup}, nil
}

func TestClientConcurrentWritesSingleInstanceNoStaleSeq(t *testing.T) {
	t.Parallel()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	gs := grpc.NewServer()
	raftkvv1.RegisterKVServiceServer(gs, &strictSeqStub{})
	go func() {
		if srvErr := gs.Serve(lis); srvErr != nil {
			return
		}
	}()
	t.Cleanup(func() { gs.Stop() })

	c, err := New(Options{
		Addrs:       []string{lis.Addr().String()},
		BaseBackoff: 5 * time.Millisecond,
		MaxBackoff:  20 * time.Millisecond,
		MaxAttempts: 5,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	const workers = 12
	const opsPerWorker = 8
	errCh := make(chan error, workers*opsPerWorker)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range opsPerWorker {
				_, pErr := c.Put(context.Background(), fmt.Sprintf("k-%d-%d", id, i), []byte("v"))
				if pErr != nil {
					errCh <- pErr
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for wErr := range errCh {
		require.NoError(t, wErr)
	}
}

func TestClientHandlesUnresolvableLeaderHint(t *testing.T) {
	t.Parallel()

	const unresolvableHint = "n2.invalid:8001"
	n1Srv := &stubKVServer{nodeID: "n1", isLeader: false, leaderAddr: unresolvableHint}
	n2Srv := &stubKVServer{nodeID: "n2", isLeader: true, leaderAddr: unresolvableHint}
	n3Srv := &stubKVServer{nodeID: "n3", isLeader: false, leaderAddr: unresolvableHint}

	n1Addr := startStubServer(t, n1Srv)
	n2Addr := startStubServer(t, n2Srv)
	n3Addr := startStubServer(t, n3Srv)

	c, err := New(Options{
		Addrs:       []string{n1Addr, n2Addr, n3Addr},
		BaseBackoff: 5 * time.Millisecond,
		MaxBackoff:  20 * time.Millisecond,
		MaxAttempts: 5,
		RPCTimeout:  500 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	// Put initially hits n1 (seed 0), receives unresolvable hint "n2.invalid:8001",
	// and must fall back to reachable seeds to locate n2 rather than looping on the bad hint.
	_, err = c.Put(context.Background(), "docker-k", []byte("v1"))
	require.NoError(t, err)
	require.Equal(t, n2Addr, c.LeaderAddr())

	// Subsequent Put should hit n2 directly and not retry n1/n3/bad hint.
	prevN2 := n2Srv.putCalls.Load()
	_, err = c.Put(context.Background(), "docker-k2", []byte("v2"))
	require.NoError(t, err)
	require.Equal(t, prevN2+1, n2Srv.putCalls.Load())
}
