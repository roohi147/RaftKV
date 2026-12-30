package integration_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/server"
	"github.com/roohi147/raftkv/pkg/client"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func reserveLocalAddrs(t *testing.T, count int) []string {
	t.Helper()
	listeners := make([]net.Listener, 0, count)
	addrs := make([]string, 0, count)
	for range count {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		listeners = append(listeners, lis)
		addrs = append(addrs, lis.Addr().String())
	}
	for _, lis := range listeners {
		require.NoError(t, lis.Close())
	}
	return addrs
}

func freeLocalAddr(t *testing.T) string {
	t.Helper()
	return reserveLocalAddrs(t, 1)[0]
}

type testCluster struct {
	t           *testing.T
	ids         []string
	nodes       map[string]*server.NodeRuntime
	clientAddrs map[string]string
	raftAddrs   map[string]string
	adminAddrs  map[string]string
	peers       []string
	rootDir     string
}

func startLocalCluster(t *testing.T) *testCluster {
	t.Helper()
	const n = 3

	ids := make([]string, n)
	raftAddrs := make(map[string]string, n)
	clientAddrs := make(map[string]string, n)
	adminAddrs := make(map[string]string, n)
	peers := make([]string, n)

	reserved := reserveLocalAddrs(t, n*2)
	for i := range n {
		id := fmt.Sprintf("n%d", i+1)
		ids[i] = id
		raftAddrs[id] = reserved[i*2]
		clientAddrs[id] = reserved[i*2+1]
		adminAddrs[id] = "127.0.0.1:0"
		peers[i] = fmt.Sprintf("%s=%s", id, raftAddrs[id])
	}

	c := &testCluster{
		t:           t,
		ids:         ids,
		nodes:       make(map[string]*server.NodeRuntime, n),
		clientAddrs: clientAddrs,
		raftAddrs:   raftAddrs,
		adminAddrs:  adminAddrs,
		peers:       peers,
		rootDir:     t.TempDir(),
	}

	for _, id := range ids {
		c.startNode(id)
	}
	return c
}

func (c *testCluster) startNode(id string) {
	c.t.Helper()
	cfg := config.Config{
		NodeID:                  id,
		RaftAddr:                c.raftAddrs[id],
		ClientAddr:              c.clientAddrs[id],
		AdminAddr:               "127.0.0.1:0",
		Peers:                   c.peers,
		DataDir:                 filepath.Join(c.rootDir, id),
		Bootstrap:               true,
		HeartbeatInterval:       40 * time.Millisecond,
		ElectionTimeoutMin:      220 * time.Millisecond,
		ElectionTimeoutMax:      440 * time.Millisecond,
		SnapshotThreshold:       10000,
		SnapshotRetain:          2,
		WALSegmentSize:          4 * 1024 * 1024,
		Fsync:                   "batch",
		MaxAppendEntries:        64,
		MaxAppendBytes:          config.DefaultMaxAppendBytes,
		MaxInflightAppends:      8,
		RaftRPCTimeout:          config.DefaultRaftRPCTimeout,
		RaftAppendTimeout:       config.DefaultRaftAppendTimeout,
		SnapshotProgressTimeout: config.DefaultSnapshotProgressTimeout,
		SnapshotInstallTimeout:  config.DefaultSnapshotInstallTimeout,
		RequestTimeout:          3 * time.Second,
		MaxKeyBytes:             1024,
		MaxValueBytes:           1024 * 1024,
		InsecureDev:             true,
		TLS:                     config.TLSConfig{Enabled: false},
		LogLevel:                "warn",
		LogFormat:               "json",
	}
	require.NoError(c.t, cfg.Validate())

	rt, err := server.NewNodeRuntime(server.RuntimeOptions{
		Config:      cfg,
		ClientAddrs: c.clientAddrs,
	})
	require.NoError(c.t, err)
	require.NoError(c.t, rt.Start())
	c.nodes[id] = rt
	c.adminAddrs[id] = rt.AdminAddr()

	c.t.Cleanup(func() {
		if node, ok := c.nodes[id]; ok && node != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if cancelErr := node.Stop(ctx); cancelErr != nil {
				c.t.Logf("cleanup stop node %s: %v", id, cancelErr)
			}
			c.nodes[id] = nil
		}
	})
}

func (c *testCluster) stopNode(id string) {
	c.t.Helper()
	node := c.nodes[id]
	if node == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(c.t, node.Stop(ctx))
	c.nodes[id] = nil
}

func (c *testCluster) waitLeader(ids ...string) (string, string) {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.ids
	}
	var leaderID string
	require.Eventually(c.t, func() bool {
		for _, id := range ids {
			node := c.nodes[id]
			if node == nil {
				continue
			}
			st, err := node.RaftNode().Status(context.Background())
			if err == nil && st.Role.String() == "leader" {
				leaderID = id
				return true
			}
		}
		return false
	}, 6*time.Second, 25*time.Millisecond)
	return leaderID, c.clientAddrs[leaderID]
}

func TestThreeNodeClusterKVAndFailover(t *testing.T) {
	c := startLocalCluster(t)
	leaderID, leaderClientAddr := c.waitLeader()

	// Readiness endpoint must report 200 OK once a leader is elected.
	httpClient := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		resp, err := httpClient.Get("http://" + c.adminAddrs[leaderID] + "/readyz")
		if err != nil {
			return false
		}
		if closeErr := resp.Body.Close(); closeErr != nil {
			return false
		}
		return resp.StatusCode == http.StatusOK
	}, 3*time.Second, 25*time.Millisecond)

	// Connect client initially targeting a follower only, then failover list.
	var followerID string
	for _, id := range c.ids {
		if id != leaderID {
			followerID = id
			break
		}
	}
	seeds := []string{c.clientAddrs[followerID]}
	for _, id := range c.ids {
		if id != followerID {
			seeds = append(seeds, c.clientAddrs[id])
		}
	}

	cl, err := client.New(client.Options{
		Addrs:       seeds,
		BaseBackoff: 20 * time.Millisecond,
		MaxBackoff:  200 * time.Millisecond,
		MaxAttempts: 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })

	ctx := context.Background()
	dedup, err := cl.Put(ctx, "alpha", []byte("one"))
	require.NoError(t, err)
	require.False(t, dedup)
	require.Equal(t, leaderClientAddr, cl.LeaderAddr())

	val, found, err := cl.Get(ctx, "alpha")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []byte("one"), val)

	// CAS success then CAS mismatch.
	casOK, err := cl.CompareAndSwap(ctx, "alpha", []byte("one"), true, []byte("two"))
	require.NoError(t, err)
	require.True(t, casOK.Swapped)

	casFail, err := cl.CompareAndSwap(ctx, "alpha", []byte("wrong"), true, []byte("three"))
	require.NoError(t, err)
	require.False(t, casFail.Swapped)
	require.True(t, casFail.KeyExists)
	require.Equal(t, []byte("two"), casFail.CurrentValue)

	// Validation error must not succeed or retry uselessly.
	_, err = cl.Put(ctx, "", []byte("bad"))
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Kill the current leader and verify transparent failover.
	c.stopNode(leaderID)
	var alive []string
	for _, id := range c.ids {
		if id != leaderID {
			alive = append(alive, id)
		}
	}
	newLeader, newLeaderAddr := c.waitLeader(alive...)

	val, found, err = cl.Get(ctx, "alpha")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []byte("two"), val)
	require.Equal(t, newLeaderAddr, cl.LeaderAddr())

	deleted, err := cl.Delete(ctx, "alpha")
	require.NoError(t, err)
	require.True(t, deleted)

	_, found, err = cl.Get(ctx, "alpha")
	require.NoError(t, err)
	require.False(t, found)
	_ = newLeader
}

func TestDuplicateRetryExactlyOnceAndLeaderHint(t *testing.T) {
	c := startLocalCluster(t)
	leaderID, leaderAddr := c.waitLeader()

	var followerID string
	for _, id := range c.ids {
		if id != leaderID {
			followerID = id
			break
		}
	}

	// Sending a Put directly to a follower returns FailedPrecondition + LeaderHint.
	fConn, err := grpc.NewClient(c.clientAddrs[followerID], grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fConn.Close()) })
	fKV := raftkvv1.NewKVServiceClient(fConn)

	_, err = fKV.Put(context.Background(), &raftkvv1.PutRequest{Key: "x", Value: []byte("1")})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	st := status.Convert(err)
	var gotHint *raftkvv1.LeaderHint
	for _, det := range st.Details() {
		if h, ok := det.(*raftkvv1.LeaderHint); ok {
			gotHint = h
		}
	}
	require.NotNil(t, gotHint)
	require.Equal(t, leaderID, gotHint.GetLeaderId())
	require.Equal(t, leaderAddr, gotHint.GetLeaderClientAddr())

	// Direct connection to leader verifies idempotent (client_id, seq) replay.
	lConn, err := grpc.NewClient(leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, lConn.Close()) })
	lKV := raftkvv1.NewKVServiceClient(lConn)

	const cid = "retry-session-1"
	casReq := &raftkvv1.CompareAndSwapRequest{
		Key:             "counter",
		ExpectedPresent: false,
		NewValue:        []byte("v1"),
		ClientId:        cid,
		Seq:             1,
	}
	r1, err := lKV.CompareAndSwap(context.Background(), casReq)
	require.NoError(t, err)
	require.True(t, r1.GetSwapped())
	require.False(t, r1.GetDeduplicated())

	// Exact duplicate retry must replay cached Swapped=true (NOT Aborted!) with Deduplicated=true.
	r2, err := lKV.CompareAndSwap(context.Background(), casReq)
	require.NoError(t, err)
	require.True(t, r2.GetSwapped())
	require.True(t, r2.GetDeduplicated())

	putReq := &raftkvv1.PutRequest{
		Key:      "k-dedup",
		Value:    []byte("v-once"),
		ClientId: cid,
		Seq:      2,
	}
	p1, err := lKV.Put(context.Background(), putReq)
	require.NoError(t, err)
	require.False(t, p1.GetDeduplicated())

	p2, err := lKV.Put(context.Background(), putReq)
	require.NoError(t, err)
	require.True(t, p2.GetDeduplicated())
}

func TestAdminMembershipAndTransferOverGRPC(t *testing.T) {
	c := startLocalCluster(t)
	leaderID, _ := c.waitLeader()

	var target string
	for _, id := range c.ids {
		if id != leaderID {
			target = id
			break
		}
	}

	cl, err := client.New(client.Options{
		Addrs:       []string{c.clientAddrs["n1"], c.clientAddrs["n2"], c.clientAddrs["n3"]},
		BaseBackoff: 20 * time.Millisecond,
		MaxBackoff:  150 * time.Millisecond,
		MaxAttempts: 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })

	ctx := context.Background()
	_, err = cl.Put(ctx, "before-xfer", []byte("ok"))
	require.NoError(t, err)

	// Transfer leadership via client API to a follower and verify switch.
	newLeader, err := cl.TransferLeadership(ctx, target)
	require.NoError(t, err)
	require.Equal(t, target, newLeader)

	// Add a non-voting learner peer entry via AdminService, then remove it cleanly.
	members, err := cl.AddNode(ctx, "learner-4", freeLocalAddr(t), true)
	require.NoError(t, err)
	require.Len(t, members, 4)

	members, err = cl.RemoveNode(ctx, "learner-4")
	require.NoError(t, err)
	require.Len(t, members, 3)

	val, found, err := cl.Get(ctx, "before-xfer")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []byte("ok"), val)
}

func TestConcurrentWritesSingleClientOverGRPC(t *testing.T) {
	c := startLocalCluster(t)
	c.waitLeader()

	cl, err := client.New(client.Options{
		Addrs:       []string{c.clientAddrs["n1"], c.clientAddrs["n2"], c.clientAddrs["n3"]},
		BaseBackoff: 15 * time.Millisecond,
		MaxBackoff:  150 * time.Millisecond,
		MaxAttempts: 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })

	const workers = 10
	const opsPerWorker = 8
	errCh := make(chan error, workers*opsPerWorker)
	doneCh := make(chan struct{})

	go func() {
		defer close(doneCh)
		for w := range workers {
			go func(id int) {
				for i := range opsPerWorker {
					key := fmt.Sprintf("cw-%d-%d", id, i)
					val := []byte(fmt.Sprintf("v-%d-%d", id, i))
					if _, pErr := cl.Put(context.Background(), key, val); pErr != nil {
						errCh <- pErr
						return
					}
				}
				errCh <- nil
			}(w)
		}
	}()

	<-doneCh
	for range workers {
		require.NoError(t, <-errCh)
	}

	// Spot-check committed keys across concurrent sessions.
	for w := range workers {
		got, found, getErr := cl.Get(context.Background(), fmt.Sprintf("cw-%d-%d", w, opsPerWorker-1))
		require.NoError(t, getErr)
		require.True(t, found)
		require.Equal(t, fmt.Sprintf("v-%d-%d", w, opsPerWorker-1), string(got))
	}
}
