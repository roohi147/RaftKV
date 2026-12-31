package integration_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/server"
	"github.com/roohi147/raftkv/internal/testutil"
	"github.com/roohi147/raftkv/pkg/client"
)

func TestObservabilityGracefulShutdownAndBackupRestore(t *testing.T) {
	c := startLocalCluster(t)
	leaderID, _ := c.waitLeader()

	cl, err := client.New(client.Options{
		Addrs:       []string{c.clientAddrs["n1"], c.clientAddrs["n2"], c.clientAddrs["n3"]},
		BaseBackoff: 15 * time.Millisecond,
		MaxBackoff:  150 * time.Millisecond,
		MaxAttempts: 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })

	ctx := context.Background()
	for i := range 25 {
		_, putErr := cl.Put(ctx, fmt.Sprintf("ops-key-%02d", i), []byte(fmt.Sprintf("ops-val-%02d", i)))
		require.NoError(t, putErr)
	}

	// Verify /metrics exposes raftkv_* Prometheus metrics on the leader.
	require.Eventually(t, func() bool {
		resp, getErr := http.Get("http://" + c.adminAddrs[leaderID] + "/metrics")
		if getErr != nil {
			return false
		}
		body, readErr := io.ReadAll(resp.Body)
		closeErr := resp.Body.Close()
		if readErr != nil || closeErr != nil || resp.StatusCode != http.StatusOK {
			return false
		}
		text := string(body)
		return containsAll(text,
			"raftkv_raft_term",
			"raftkv_raft_role",
			"raftkv_raft_commit_index",
			"raftkv_raft_applied_index",
			"raftkv_kv_requests_total",
			"raftkv_wal_fsync_duration_seconds",
			"raftkv_kv_keys",
		)
	}, 3*time.Second, 50*time.Millisecond)

	// Download consistent backup snapshot to disk.
	backupPath := filepath.Join(t.TempDir(), "cluster-backup.snap")
	bf, err := os.OpenFile(backupPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) //nolint:gosec // test backup temp file
	require.NoError(t, err)
	bIdx, bTerm, err := cl.Backup(ctx, bf)
	require.NoError(t, err)
	require.NoError(t, bf.Close())
	require.GreaterOrEqual(t, bIdx, uint64(25))
	require.GreaterOrEqual(t, bTerm, uint64(1))

	// Graceful leader shutdown: transfers leadership cleanly and exits well under 10s.
	shutStart := time.Now()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	require.NoError(t, c.nodes[leaderID].Stop(shutCtx))
	shutCancel()
	c.nodes[leaderID] = nil
	require.Less(t, time.Since(shutStart), 10*time.Second)

	// Surviving two nodes must already have a leader (transferred cleanly) and serve reads/writes.
	var alive []string
	for _, id := range c.ids {
		if id != leaderID {
			alive = append(alive, id)
		}
	}
	c.waitLeader(alive...)
	val, found, err := cl.Get(ctx, "ops-key-24")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []byte("ops-val-24"), val)

	// Boot a brand-new standalone single-node cluster from the downloaded backup.
	restDir := t.TempDir()
	restRaft := testutil.FreeAddr(t)
	restClient := testutil.FreeAddr(t)
	restAdmin := testutil.FreeAddr(t)
	require.NoError(t, server.RestoreFromBackup(restDir, "restored-1", restRaft, backupPath))

	restCfg := config.Config{
		NodeID:                  "restored-1",
		RaftAddr:                restRaft,
		ClientAddr:              restClient,
		AdminAddr:               restAdmin,
		Peers:                   []string{"restored-1=" + restRaft},
		DataDir:                 restDir,
		Bootstrap:               true,
		HeartbeatInterval:       30 * time.Millisecond,
		ElectionTimeoutMin:      180 * time.Millisecond,
		ElectionTimeoutMax:      360 * time.Millisecond,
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
	require.NoError(t, restCfg.Validate())

	restRT, err := server.NewNodeRuntime(server.RuntimeOptions{Config: restCfg})
	require.NoError(t, err)
	require.NoError(t, restRT.Start())
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, restRT.Stop(stopCtx))
	})

	require.Eventually(t, func() bool {
		st, stErr := restRT.RaftNode().Status(context.Background())
		return stErr == nil && st.Role.String() == "leader"
	}, 4*time.Second, 20*time.Millisecond)

	restCl, err := client.New(client.Options{
		Addrs:       []string{restClient},
		BaseBackoff: 15 * time.Millisecond,
		MaxBackoff:  100 * time.Millisecond,
		MaxAttempts: 5,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, restCl.Close()) })

	for i := range 25 {
		got, ok, getErr := restCl.Get(ctx, fmt.Sprintf("ops-key-%02d", i))
		require.NoError(t, getErr)
		require.True(t, ok)
		require.Equal(t, fmt.Sprintf("ops-val-%02d", i), string(got))
	}
}

func containsAll(haystack string, needles ...string) bool {
	for _, n := range needles {
		if !containsStr(haystack, n) {
			return false
		}
	}
	return true
}

func containsStr(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexStr(s, sub) >= 0)
}

func indexStr(s, sub string) int {
	for i := 0; i <= len(s)-len(sub); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
