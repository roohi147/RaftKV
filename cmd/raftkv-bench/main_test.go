package main

import (
	"bytes"
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/server"
)

func freeBenchAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	return addr
}

func TestParseFlagsValidation(t *testing.T) {
	t.Parallel()

	_, err := parseFlags([]string{"--clients", "0"})
	require.Error(t, err)
	_, err = parseFlags([]string{"--read-ratio", "1.5"})
	require.Error(t, err)
	_, err = parseFlags([]string{"--duration", "0s"})
	require.Error(t, err)

	_, err = parseFlags([]string{"--workload", "invalid"})
	require.Error(t, err)
	_, err = parseFlags([]string{"--pattern", "zipf"})
	require.Error(t, err)
	_, err = parseFlags([]string{"--txn-keys", "100"})
	require.Error(t, err)

	cfg, err := parseFlags([]string{"--clients", "8", "--duration", "2s", "--warmup", "0s", "--read-ratio", "0.95", "--value-size", "4096", "--workload", "scan", "--pattern", "seq", "--scan-limit", "25", "--insecure-dev"})
	require.NoError(t, err)
	require.Equal(t, 8, cfg.clients)
	require.Equal(t, 4096, cfg.valueSize)
	require.Equal(t, "scan", cfg.workload)
	require.Equal(t, "seq", cfg.pattern)
	require.Equal(t, 25, cfg.scanLimit)
}

func TestBenchSingleNodeMarkdownOutput(t *testing.T) {
	t.Parallel()

	raftAddr := freeBenchAddr(t)
	clientAddr := freeBenchAddr(t)
	adminAddr := freeBenchAddr(t)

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
		LogLevel:                "error",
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

	var out bytes.Buffer
	err = run([]string{
		"--addrs", clientAddr,
		"--clients", "4",
		"--warmup", "100ms",
		"--duration", "300ms",
		"--read-ratio", "0.5",
		"--key-space", "20",
		"--value-size", "128",
		"--insecure-dev",
		"--label", "smoke-test",
	}, &out)
	require.NoError(t, err)
	require.Contains(t, out.String(), "| Scenario |")
	require.Contains(t, out.String(), "| smoke-test |")

	for _, extraArgs := range [][]string{
		{"--addrs", clientAddr, "--clients", "2", "--warmup", "50ms", "--duration", "200ms", "--workload", "scan", "--pattern", "seq", "--scan-limit", "10", "--key-space", "20", "--insecure-dev", "--label", "scan-smoke"},
		{"--addrs", clientAddr, "--clients", "2", "--warmup", "50ms", "--duration", "200ms", "--workload", "scan-prefix", "--scan-limit", "10", "--key-space", "20", "--insecure-dev", "--label", "prefix-smoke"},
		{"--addrs", clientAddr, "--clients", "2", "--warmup", "50ms", "--duration", "200ms", "--workload", "txn", "--txn-keys", "2", "--key-space", "20", "--insecure-dev", "--label", "txn-smoke"},
	} {
		var wOut bytes.Buffer
		require.NoError(t, run(extraArgs, &wOut))
		require.Contains(t, wOut.String(), "| Scenario |")
	}
}
