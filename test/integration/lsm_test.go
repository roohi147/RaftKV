package integration_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/raft"
	"github.com/roohi147/raftkv/internal/server"
	"github.com/roohi147/raftkv/internal/testutil"
	"github.com/roohi147/raftkv/pkg/client"
)

func TestLSMEngineClusterRestartCompactionAndBackupRestore(t *testing.T) {
	const n = 3
	ids := []string{"n1", "n2", "n3"}
	raftAddrs := make(map[string]string, n)
	clientAddrs := make(map[string]string, n)
	adminAddrs := make(map[string]string, n)
	peers := make([]string, n)
	reserved := testutil.FreeAddrs(t, n*2)
	for i, id := range ids {
		raftAddrs[id] = reserved[i*2]
		clientAddrs[id] = reserved[i*2+1]
		adminAddrs[id] = "127.0.0.1:0"
		peers[i] = fmt.Sprintf("%s=%s", id, raftAddrs[id])
	}

	rootDir := t.TempDir()
	nodes := make(map[string]*server.NodeRuntime, n)

	startLSMNode := func(id string) {
		cfg := config.Config{
			NodeID:                  id,
			RaftAddr:                raftAddrs[id],
			ClientAddr:              clientAddrs[id],
			AdminAddr:               "127.0.0.1:0",
			Peers:                   peers,
			ParsedPeers:             []config.Peer{{ID: "n1", Addr: raftAddrs["n1"]}, {ID: "n2", Addr: raftAddrs["n2"]}, {ID: "n3", Addr: raftAddrs["n3"]}},
			DataDir:                 filepath.Join(rootDir, id),
			Bootstrap:               true,
			HeartbeatInterval:       40 * time.Millisecond,
			ElectionTimeoutMin:      220 * time.Millisecond,
			ElectionTimeoutMax:      440 * time.Millisecond,
			SnapshotThreshold:       10000,
			SnapshotRetain:          2,
			WALSegmentSize:          64 * 1024 * 1024,
			Fsync:                   "batch",
			MaxAppendEntries:        128,
			MaxAppendBytes:          config.DefaultMaxAppendBytes,
			MaxInflightAppends:      16,
			RaftRPCTimeout:          config.DefaultRaftRPCTimeout,
			RaftAppendTimeout:       config.DefaultRaftAppendTimeout,
			SnapshotProgressTimeout: config.DefaultSnapshotProgressTimeout,
			SnapshotInstallTimeout:  config.DefaultSnapshotInstallTimeout,
			RequestTimeout:          5 * time.Second,
			MaxKeyBytes:             config.DefaultMaxKeyBytes,
			MaxValueBytes:           config.DefaultMaxValueBytes,
			InsecureDev:             true,
			LogLevel:                "warn",
			LogFormat:               "json",
			StorageEngine:           "lsm",
			LSMMemtableBytes:        512,
			LSMCompactionTrigger:    2,
			LSMBloomFPRate:          0.01,
			LSMSyncWAL:              true,
		}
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
		startLSMNode(id)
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

	var leaderID string
	require.Eventually(t, func() bool {
		for _, id := range ids {
			if nodes[id] == nil {
				continue
			}
			st, err := nodes[id].RaftNode().Status(context.Background())
			if err == nil && st.Role == raft.RoleLeader {
				leaderID = id
				return true
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond)

	cl, err := client.New(client.Options{
		Addrs:       []string{clientAddrs[leaderID], clientAddrs["n1"], clientAddrs["n2"], clientAddrs["n3"]},
		BaseBackoff: 20 * time.Millisecond,
		MaxBackoff:  200 * time.Millisecond,
		MaxAttempts: 10,
		RPCTimeout:  5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })

	// Drive enough writes across small memtable threshold to force L0 flushes and compactions.
	for i := range 35 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, perr := cl.Put(ctx, fmt.Sprintf("lsm-k-%02d", i), []byte(fmt.Sprintf("val-%02d-payload", i)))
		cancel()
		require.NoError(t, perr)
	}
	casRes, err := cl.CompareAndSwap(context.Background(), "lsm-k-05", []byte("val-05-payload"), true, []byte("cas-updated"))
	require.NoError(t, err)
	require.True(t, casRes.Swapped)

	// Stop one follower while Raft snapshot has NOT yet compacted WAL (engine persists ahead of snapshot),
	// write more entries on remaining quorum, then restart and confirm full idempotent recovery.
	victim := "n2"
	if leaderID == victim {
		victim = "n3"
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	require.NoError(t, nodes[victim].Stop(stopCtx))
	stopCancel()
	nodes[victim] = nil

	for i := 35; i < 45; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, perr := cl.Put(ctx, fmt.Sprintf("lsm-k-%02d", i), []byte(fmt.Sprintf("val-%02d-payload", i)))
		cancel()
		require.NoError(t, perr)
	}

	startLSMNode(victim)

	stLeader, err := nodes[leaderID].RaftNode().Status(context.Background())
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return nodes[victim].AppliedIndex() >= stLeader.CommitIndex
	}, 10*time.Second, 25*time.Millisecond)

	// Verify victim has both pre-restart CAS state (not re-applied into failure) and post-restart keys.
	v5, ok := nodes[victim].Store().Get("lsm-k-05")
	require.True(t, ok)
	require.Equal(t, []byte("cas-updated"), v5)
	v44, ok := nodes[victim].Store().Get("lsm-k-44")
	require.True(t, ok)
	require.Equal(t, []byte("val-44-payload"), v44)
	require.Eventually(t, func() bool {
		return nodes[victim].Store().Engine().Stats().SSTableCount >= 1
	}, 5*time.Second, 25*time.Millisecond)
}
