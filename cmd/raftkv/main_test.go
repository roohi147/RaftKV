package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/server"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	return addr
}

func TestCLISingleNodeRoundTrip(t *testing.T) {
	t.Parallel()

	raftAddr := freeAddr(t)
	clientAddr := freeAddr(t)
	adminAddr := freeAddr(t)

	cfg := config.Config{
		NodeID:                  "n1",
		RaftAddr:                raftAddr,
		ClientAddr:              clientAddr,
		AdminAddr:               adminAddr,
		Peers:                   []string{"n1=" + raftAddr},
		DataDir:                 filepath.Join(t.TempDir(), "n1"),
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
	require.NoError(t, cfg.Validate())

	rt, err := server.NewNodeRuntime(server.RuntimeOptions{Config: cfg})
	require.NoError(t, err)
	require.NoError(t, rt.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, rt.Stop(ctx))
	})

	require.Eventually(t, func() bool {
		st, stErr := rt.RaftNode().Status(context.Background())
		return stErr == nil && st.Role.String() == "leader"
	}, 3*time.Second, 20*time.Millisecond)

	runCLI := func(args ...string) (string, error) {
		var out, errBuf bytes.Buffer
		cmd := newRootCmd(&out, &errBuf)
		full := append([]string{"--addrs", clientAddr, "--admin-addr", adminAddr, "--insecure-dev", "--json"}, args...)
		cmd.SetArgs(full)
		runErr := cmd.Execute()
		return out.String(), runErr
	}

	out, err := runCLI("put", "hello", "world")
	require.NoError(t, err)
	var putJSON map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &putJSON))
	require.Equal(t, true, putJSON["ok"])

	out, err = runCLI("get", "hello")
	require.NoError(t, err)
	var getJSON map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &getJSON))
	require.Equal(t, "world", getJSON["value"])

	out, err = runCLI("cas", "hello", "world", "universe")
	require.NoError(t, err)
	var casJSON map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &casJSON))
	require.Equal(t, true, casJSON["swapped"])

	_, err = runCLI("put", "scan/a", "1")
	require.NoError(t, err)
	_, err = runCLI("put", "scan/b", "2")
	require.NoError(t, err)

	out, err = runCLI("scan-prefix", "scan/", "--limit", "1")
	require.NoError(t, err)
	var scanJSON map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &scanJSON))
	require.Equal(t, true, scanJSON["has_more"])
	require.NotEmpty(t, scanJSON["next_cursor"])

	cursor, ok := scanJSON["next_cursor"].(string)
	require.True(t, ok)
	_, err = runCLI("scan", "scan/a", "scan/z", "--cursor", cursor)
	require.Error(t, err) // cursor bound to scan-prefix cannot be used for different scan range

	out, err = runCLI("scan-prefix", "scan/", "--limit", "2", "--cursor", cursor)
	require.NoError(t, err)
	var scanPage2 map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &scanPage2))
	require.Equal(t, false, scanPage2["has_more"])

	out, err = runCLI("txn", "--if", "scan/a=1", "--if-absent", "txn/c", "--put", "scan/a=10", "--put", "txn/c=30", "--delete", "scan/b")
	require.NoError(t, err)
	var txnJSON map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &txnJSON))
	require.Equal(t, true, txnJSON["succeeded"])
	require.InDelta(t, 3.0, txnJSON["applied_ops"], 0.001)

	_, err = runCLI("txn", "--if", "scan/a=wrong", "--put", "txn/c=999")
	require.Error(t, err)

	_, err = runCLI("status")
	require.NoError(t, err)

	_, err = runCLI("members")
	require.NoError(t, err)

	// Phase 11 operational subcommands.
	out, err = runCLI("health")
	require.NoError(t, err)
	var healthJSON map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &healthJSON))
	require.Equal(t, true, healthJSON["healthy"])

	out, err = runCLI("storage-stats")
	require.NoError(t, err)
	var storJSON map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &storJSON))
	require.Contains(t, storJSON, "raftkv_kv_keys")

	out, err = runCLI("snapshot-status")
	require.NoError(t, err)
	require.Contains(t, out, "commit_index")

	out, err = runCLI("replication-status")
	require.NoError(t, err)
	require.Contains(t, out, "last_log_index")

	out, err = runCLI("diagnostics")
	require.NoError(t, err)
	require.Contains(t, out, "metrics")

	backupFile := filepath.Join(t.TempDir(), "cluster.snap")
	_, err = runCLI("backup", "-o", backupFile)
	require.NoError(t, err)

	out, err = runCLI("verify-backup", "-f", backupFile)
	require.NoError(t, err)
	var vJSON map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &vJSON))
	require.Equal(t, true, vJSON["valid"])

	out, err = runCLI("delete", "hello")
	require.NoError(t, err)
	var delJSON map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &delJSON))
	require.Equal(t, true, delJSON["deleted"])
}
