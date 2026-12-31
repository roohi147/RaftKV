package integration_test

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/server"
	"github.com/roohi147/raftkv/internal/testutil"
	"github.com/roohi147/raftkv/pkg/client"
)

func buildLargeTestCluster(t *testing.T, maxKeyBytes, maxValueBytes int) *testCluster {
	t.Helper()
	const n = 3

	ids := make([]string, n)
	raftAddrs := make(map[string]string, n)
	clientAddrs := make(map[string]string, n)
	adminAddrs := make(map[string]string, n)
	peers := make([]string, n)

	reserved := testutil.FreeAddrs(t, n*2)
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
		c.startNodeWithLimits(id, maxKeyBytes, maxValueBytes)
	}
	return c
}

func (c *testCluster) startNodeWithLimits(id string, maxKeyBytes, maxValueBytes int) {
	c.t.Helper()
	cfg := config.Default()
	cfg.NodeID = id
	cfg.RaftAddr = c.raftAddrs[id]
	cfg.ClientAddr = c.clientAddrs[id]
	cfg.AdminAddr = "127.0.0.1:0"
	cfg.Peers = c.peers
	cfg.DataDir = filepath.Join(c.rootDir, id)
	cfg.Bootstrap = true
	cfg.HeartbeatInterval = config.DefaultHeartbeatInterval
	cfg.ElectionTimeoutMin = config.DefaultElectionTimeoutMin
	cfg.ElectionTimeoutMax = config.DefaultElectionTimeoutMax
	cfg.SnapshotThreshold = 10000
	cfg.WALSegmentSize = 64 * 1024 * 1024
	cfg.Fsync = "always"
	cfg.MaxAppendEntries = 512
	cfg.MaxInflightAppends = 16
	cfg.MaxKeyBytes = maxKeyBytes
	cfg.MaxValueBytes = maxValueBytes
	cfg.InsecureDev = true
	cfg.TLS.Enabled = false
	cfg.LogLevel = "warn"
	cfg.LogFormat = "json"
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

func TestFollowerCatchUpOver4MB64KBEntries(t *testing.T) {
	c := buildLargeTestCluster(t, config.DefaultMaxKeyBytes, config.DefaultMaxValueBytes)
	leaderID, _ := c.waitLeader()

	var victim string
	for _, id := range c.ids {
		if id != leaderID {
			victim = id
			break
		}
	}
	c.stopNode(victim)

	cl, err := client.New(client.Options{
		Addrs:       []string{c.clientAddrs[leaderID], c.clientAddrs[c.ids[0]], c.clientAddrs[c.ids[1]], c.clientAddrs[c.ids[2]]},
		BaseBackoff: 20 * time.Millisecond,
		MaxBackoff:  200 * time.Millisecond,
		MaxAttempts: 12,
		RPCTimeout:  5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })

	// Write 120 x 64 KiB entries (~7.5 MiB total > 4 MiB default gRPC limit)
	// while snapshot_threshold is 10000 so catch-up must use log AppendEntries.
	const numEntries = 120
	payload := bytes.Repeat([]byte("A"), 64*1024)
	for i := range numEntries {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		val := make([]byte, len(payload))
		copy(val, payload)
		val[0] = byte(i)
		_, putErr := cl.Put(ctx, fmt.Sprintf("big-%03d", i), val)
		cancel()
		require.NoError(t, putErr)
	}

	stLeader, err := c.nodes[leaderID].RaftNode().Status(context.Background())
	require.NoError(t, err)
	targetIdx := stLeader.CommitIndex

	// Restart lagging follower and verify it catches up completely over GRPCTransport.
	c.startNodeWithLimits(victim, config.DefaultMaxKeyBytes, config.DefaultMaxValueBytes)

	require.Eventually(t, func() bool {
		st, stErr := c.nodes[victim].RaftNode().Status(context.Background())
		return stErr == nil && st.SnapshotIndex == 0 && st.LastApplied >= targetIdx
	}, 15*time.Second, 50*time.Millisecond, "restarted follower stuck catching up over 4 MB of 64 KB entries")

	for i := range numEntries {
		got, ok := c.nodes[victim].Store().Get(fmt.Sprintf("big-%03d", i))
		require.True(t, ok, "missing key big-%03d on caught-up follower", i)
		require.Len(t, got, 64*1024)
		require.Equal(t, byte(i), got[0])
	}
}

func TestMaxSizePutAndCASReplication(t *testing.T) {
	// Also exercise larger-than-default max_value_bytes (2.5 MiB) so a single legal CAS
	// carries ~5 MiB (ExpectedValue + NewValue), above the 4 MiB gRPC default.
	const maxVal = 2560 * 1024 // 2.5 MiB
	c := buildLargeTestCluster(t, config.DefaultMaxKeyBytes, maxVal)
	leaderID, _ := c.waitLeader()

	cl, err := client.New(client.Options{
		Addrs:       []string{c.clientAddrs[leaderID], c.clientAddrs[c.ids[0]], c.clientAddrs[c.ids[1]], c.clientAddrs[c.ids[2]]},
		BaseBackoff: 20 * time.Millisecond,
		MaxBackoff:  200 * time.Millisecond,
		MaxAttempts: 12,
		RPCTimeout:  10 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })

	maxKey := string(bytes.Repeat([]byte("k"), config.DefaultMaxKeyBytes))
	val1 := bytes.Repeat([]byte("1"), maxVal)
	val2 := bytes.Repeat([]byte("2"), maxVal)

	ctx1, cancel1 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel1()
	_, err = cl.Put(ctx1, maxKey, val1)
	require.NoError(t, err)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()
	casRes, err := cl.CompareAndSwap(ctx2, maxKey, val1, true, val2)
	require.NoError(t, err)
	require.True(t, casRes.Swapped)

	stLeader, err := c.nodes[leaderID].RaftNode().Status(context.Background())
	require.NoError(t, err)
	for _, id := range c.ids {
		require.Eventually(t, func() bool {
			st, stErr := c.nodes[id].RaftNode().Status(context.Background())
			if stErr != nil || st.LastApplied < stLeader.CommitIndex {
				return false
			}
			got, ok := c.nodes[id].Store().Get(maxKey)
			return ok && len(got) == maxVal && got[0] == '2' && got[maxVal-1] == '2'
		}, 10*time.Second, 25*time.Millisecond, "node %s failed to replicate max-size CAS", id)
	}
}

func TestConcurrent1MBWrites12Clients(t *testing.T) {
	c := buildLargeTestCluster(t, config.DefaultMaxKeyBytes, config.DefaultMaxValueBytes)
	_, _ = c.waitLeader()
	seeds := []string{c.clientAddrs["n1"], c.clientAddrs["n2"], c.clientAddrs["n3"]}

	const numClients = 12
	type ackedWrite struct {
		key string
		val []byte
	}
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		acked []ackedWrite
		errs  []error
	)

	valTemplate := bytes.Repeat([]byte("Z"), 1024*1024)
	for cid := range numClients {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cl, err := client.New(client.Options{
				Addrs:       seeds,
				BaseBackoff: 20 * time.Millisecond,
				MaxBackoff:  300 * time.Millisecond,
				MaxAttempts: 12,
				RPCTimeout:  5 * time.Second,
			})
			if err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
				return
			}
			defer func() {
				if cErr := cl.Close(); cErr != nil {
					mu.Lock()
					errs = append(errs, fmt.Errorf("client %d close: %w", id, cErr))
					mu.Unlock()
				}
			}()

			key := fmt.Sprintf("c1m-%02d", id)
			val := make([]byte, len(valTemplate))
			copy(val, valTemplate)
			tag := fmt.Sprintf("client-%02d-", id)
			copy(val, tag)
			copy(val[len(val)-len(tag):], tag)

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			_, putErr := cl.Put(ctx, key, val)
			cancel()
			mu.Lock()
			if putErr != nil {
				errs = append(errs, fmt.Errorf("client %d: %w", id, putErr))
			} else {
				acked = append(acked, ackedWrite{key: key, val: val})
			}
			mu.Unlock()
		}(cid)
	}
	wg.Wait()
	require.Empty(t, errs)
	require.Len(t, acked, numClients)

	readCl, err := client.New(client.Options{Addrs: seeds, RPCTimeout: 5 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, readCl.Close()) })

	for _, w := range acked {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		got, ok, getErr := readCl.Get(ctx, w.key)
		cancel()
		require.NoError(t, getErr)
		require.True(t, ok)
		require.Equal(t, w.val, got)
	}

	leaderID, _ := c.waitLeader()
	stLeader, err := c.nodes[leaderID].RaftNode().Status(context.Background())
	require.NoError(t, err)
	for _, id := range c.ids {
		require.Eventually(t, func() bool {
			st, stErr := c.nodes[id].RaftNode().Status(context.Background())
			if stErr != nil || st.LastApplied < stLeader.CommitIndex {
				return false
			}
			for _, w := range acked {
				v, ok := c.nodes[id].Store().Get(w.key)
				if !ok || !bytes.Equal(v, w.val) {
					return false
				}
			}
			return true
		}, 10*time.Second, 25*time.Millisecond, "node %s did not converge on 12x 1 MB writes", id)
	}
}

func TestLargeRequestBoundsExactBelowAndAboveLimit(t *testing.T) {
	const maxKey = 256
	const maxVal = 512 * 1024 // 512 KiB
	c := buildLargeTestCluster(t, maxKey, maxVal)
	leaderID, _ := c.waitLeader()
	seeds := []string{c.clientAddrs[leaderID], c.clientAddrs["n1"], c.clientAddrs["n2"], c.clientAddrs["n3"]}

	cl, err := client.New(client.Options{Addrs: seeds, RPCTimeout: 8 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Just below limits.
	kBelow := string(bytes.Repeat([]byte("b"), maxKey-1))
	vBelow := bytes.Repeat([]byte("v"), maxVal-1)
	_, err = cl.Put(ctx, kBelow, vBelow)
	require.NoError(t, err)
	got, ok, err := cl.Get(ctx, kBelow)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, got, maxVal-1)

	// Exact limits on both Put and CAS.
	kExact := string(bytes.Repeat([]byte("e"), maxKey))
	vExact1 := bytes.Repeat([]byte("1"), maxVal)
	vExact2 := bytes.Repeat([]byte("2"), maxVal)
	_, err = cl.Put(ctx, kExact, vExact1)
	require.NoError(t, err)
	casRes, err := cl.CompareAndSwap(ctx, kExact, vExact1, true, vExact2)
	require.NoError(t, err)
	require.True(t, casRes.Swapped)

	// Exceeding limits must reject with InvalidArgument without corrupting exact entry.
	_, err = cl.Put(ctx, string(bytes.Repeat([]byte("x"), maxKey+1)), []byte("ok"))
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = cl.Put(ctx, "oversized-val", bytes.Repeat([]byte("y"), maxVal+1))
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = cl.CompareAndSwap(ctx, kExact, bytes.Repeat([]byte("y"), maxVal+1), true, vExact1)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = cl.CompareAndSwap(ctx, kExact, vExact2, true, bytes.Repeat([]byte("y"), maxVal+1))
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	gotExact, ok, err := cl.Get(ctx, kExact)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, vExact2, gotExact)
}

func TestLargeRequestLeaderFailoverAndFollowerRestart(t *testing.T) {
	c := buildLargeTestCluster(t, config.DefaultMaxKeyBytes, config.DefaultMaxValueBytes)
	leaderID, _ := c.waitLeader()
	seeds := []string{c.clientAddrs["n1"], c.clientAddrs["n2"], c.clientAddrs["n3"]}

	cl, err := client.New(client.Options{
		Addrs:       seeds,
		BaseBackoff: 30 * time.Millisecond,
		MaxBackoff:  300 * time.Millisecond,
		MaxAttempts: 15,
		RPCTimeout:  8 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })

	var follower string
	for _, id := range c.ids {
		if id != leaderID {
			follower = id
			break
		}
	}

	// Stop one follower while writing 6 x 512 KiB entries (~3 MiB) to remaining quorum,
	// then kill/stop current leader mid-sequence and restart follower.
	c.stopNode(follower)
	val := bytes.Repeat([]byte("L"), 512*1024)
	for i := range 6 {
		if i == 3 {
			c.stopNode(leaderID)
			c.startNodeWithLimits(follower, config.DefaultMaxKeyBytes, config.DefaultMaxValueBytes)
			c.waitLeader()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		payload := make([]byte, len(val))
		copy(payload, val)
		payload[0] = byte('A' + i)
		_, putErr := cl.Put(ctx, fmt.Sprintf("failover-big-%d", i), payload)
		cancel()
		require.NoError(t, putErr)
	}

	// Restart killed former leader and verify full convergence across all 3 nodes.
	c.startNodeWithLimits(leaderID, config.DefaultMaxKeyBytes, config.DefaultMaxValueBytes)
	curLeader, _ := c.waitLeader()
	stLeader, err := c.nodes[curLeader].RaftNode().Status(context.Background())
	require.NoError(t, err)

	for _, id := range c.ids {
		require.Eventually(t, func() bool {
			st, stErr := c.nodes[id].RaftNode().Status(context.Background())
			if stErr != nil || st.LastApplied < stLeader.CommitIndex {
				return false
			}
			for i := range 6 {
				v, ok := c.nodes[id].Store().Get(fmt.Sprintf("failover-big-%d", i))
				if !ok || len(v) != len(val) || v[0] != byte('A'+i) {
					return false
				}
			}
			return true
		}, 15*time.Second, 50*time.Millisecond, "node %s failed convergence after large failover+restart", id)
	}
}
