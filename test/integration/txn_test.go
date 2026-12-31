package integration_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/raft"
	"github.com/roohi147/raftkv/internal/server"
	"github.com/roohi147/raftkv/internal/testutil"
	"github.com/roohi147/raftkv/pkg/client"
)

func TestTxnConcurrentConflictsFailoverAndRecovery(t *testing.T) {
	const n = 3
	ids := []string{"n1", "n2", "n3"}
	raftAddrs := make(map[string]string, n)
	clientAddrs := make(map[string]string, n)
	adminAddrs := make(map[string]string, n)
	peers := make([]string, n)
	for i, id := range ids {
		raftAddrs[id] = testutil.FreeAddr(t)
		clientAddrs[id] = testutil.FreeAddr(t)
		adminAddrs[id] = testutil.FreeAddr(t)
		peers[i] = fmt.Sprintf("%s=%s", id, raftAddrs[id])
	}

	rootDir := t.TempDir()
	nodes := make(map[string]*server.NodeRuntime, n)

	startNode := func(id string) {
		cfg := config.Default()
		cfg.NodeID = id
		cfg.RaftAddr = raftAddrs[id]
		cfg.ClientAddr = clientAddrs[id]
		cfg.AdminAddr = adminAddrs[id]
		cfg.Peers = peers
		cfg.DataDir = filepath.Join(rootDir, id)
		cfg.Bootstrap = true
		cfg.HeartbeatInterval = 40 * time.Millisecond
		cfg.ElectionTimeoutMin = 220 * time.Millisecond
		cfg.ElectionTimeoutMax = 440 * time.Millisecond
		cfg.SnapshotThreshold = 25
		cfg.Fsync = "batch"
		cfg.InsecureDev = true
		cfg.TLS.Enabled = false
		cfg.LogLevel = "warn"
		cfg.StorageEngine = "lsm"
		cfg.LSMMemtableBytes = 512
		cfg.LSMCompactionTrigger = 2
		require.NoError(t, cfg.Validate())

		rt, err := server.NewNodeRuntime(server.RuntimeOptions{
			Config:      cfg,
			ClientAddrs: clientAddrs,
		})
		require.NoError(t, err)
		require.NoError(t, rt.Start())
		nodes[id] = rt
	}

	for _, id := range ids {
		startNode(id)
	}
	t.Cleanup(func() {
		for _, id := range ids {
			if nodes[id] != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				require.NoError(t, nodes[id].Stop(ctx))
				cancel()
			}
		}
	})

	waitLeader := func() string {
		var lid string
		require.Eventually(t, func() bool {
			for _, id := range ids {
				if nodes[id] == nil {
					continue
				}
				st, err := nodes[id].RaftNode().Status(context.Background())
				if err == nil && st.Role == raft.RoleLeader {
					lid = id
					return true
				}
			}
			return false
		}, 6*time.Second, 20*time.Millisecond)
		return lid
	}

	leaderID := waitLeader()
	seeds := []string{clientAddrs["n1"], clientAddrs["n2"], clientAddrs["n3"]}

	setupCl, err := client.New(client.Options{Addrs: seeds, RPCTimeout: 5 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, setupCl.Close()) })

	// Conservation invariant: acct/a + acct/b == 200 across all concurrent txns and crashes.
	res, err := setupCl.BeginTxn().
		IfAbsent("acct/a").
		IfAbsent("acct/b").
		Put("acct/a", []byte("100")).
		Put("acct/b", []byte("100")).
		Commit(context.Background())
	require.NoError(t, err)
	require.True(t, res.Succeeded)
	require.Equal(t, uint64(2), res.AppliedOps)

	// Abort before commit must return ErrTxnAborted and leave state unchanged.
	aborted := setupCl.BeginTxn().Put("acct/a", []byte("9999"))
	aborted.Abort()
	_, err = aborted.Commit(context.Background())
	require.ErrorIs(t, err, client.ErrTxnAborted)

	var wg sync.WaitGroup
	var totalCommitted atomic.Int64

	// 6 concurrent workers executing optimistic compare-and-transfer transactions.
	for w := range 6 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			cl, cerr := client.New(client.Options{
				Addrs:       seeds,
				BaseBackoff: 15 * time.Millisecond,
				MaxBackoff:  150 * time.Millisecond,
				MaxAttempts: 12,
				RPCTimeout:  5 * time.Second,
			})
			if cerr != nil {
				return
			}
			defer func() {
				if cerr := cl.Close(); cerr != nil {
					t.Logf("close txn worker client: %v", cerr)
				}
			}()

			for i := range 8 {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				aRaw, aOK, aErr := cl.Get(ctx, "acct/a")
				bRaw, bOK, bErr := cl.Get(ctx, "acct/b")
				if aErr != nil || bErr != nil || !aOK || !bOK {
					cancel()
					continue
				}
				aVal, aConvErr := strconv.Atoi(string(aRaw))
				bVal, bConvErr := strconv.Atoi(string(bRaw))
				if aConvErr != nil || bConvErr != nil {
					cancel()
					continue
				}
				delta := 5
				if worker%2 == 1 {
					delta = -5
				}
				if aVal-delta < 0 || bVal+delta < 0 {
					cancel()
					continue
				}
				txRes, txErr := cl.BeginTxn().
					IfValue("acct/a", aRaw).
					IfValue("acct/b", bRaw).
					Put("acct/a", []byte(strconv.Itoa(aVal-delta))).
					Put("acct/b", []byte(strconv.Itoa(bVal+delta))).
					Put(fmt.Sprintf("audit/%d/%d", worker, i), []byte("ok")).
					Commit(ctx)
				cancel()
				if txErr == nil && txRes.Succeeded {
					totalCommitted.Add(1)
				}
			}
		}(w)
	}

	// Stop the current leader mid-workload, verify failover & later restart recovery.
	time.Sleep(150 * time.Millisecond)
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	require.NoError(t, nodes[leaderID].Stop(stopCtx))
	stopCancel()
	nodes[leaderID] = nil

	wg.Wait()
	require.GreaterOrEqual(t, totalCommitted.Load(), int64(3))

	// Restart stopped former leader and ensure all nodes converge to A + B == 200.
	startNode(leaderID)
	newLeader := waitLeader()

	stL, err := nodes[newLeader].RaftNode().Status(context.Background())
	require.NoError(t, err)
	for _, id := range ids {
		require.Eventually(t, func() bool {
			st, serr := nodes[id].RaftNode().Status(context.Background())
			return serr == nil && st.LastApplied >= stL.CommitIndex
		}, 10*time.Second, 25*time.Millisecond)

		aBytes, okA := nodes[id].Store().Get("acct/a")
		bBytes, okB := nodes[id].Store().Get("acct/b")
		require.True(t, okA && okB)
		aInt, errA := strconv.Atoi(string(aBytes))
		bInt, errB := strconv.Atoi(string(bBytes))
		require.NoError(t, errA)
		require.NoError(t, errB)
		require.Equal(t, 200, aInt+bInt, "node %s violated conservation invariant", id)
	}
}
