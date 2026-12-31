package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/kv"
	"github.com/roohi147/raftkv/internal/raft"
	"github.com/roohi147/raftkv/internal/testutil"
)

// TestPeriodicSnapshotUpdatesSizeMetric verifies that automatic snapshots, not only
// manual snapshots and backups, update raftkv_snapshot_size_bytes.
func TestPeriodicSnapshotUpdatesSizeMetric(t *testing.T) {
	t.Parallel()

	raftAddr := testutil.FreeAddr(t)
	cfg := config.Default()
	cfg.NodeID = "n1"
	cfg.RaftAddr = raftAddr
	cfg.ClientAddr = testutil.FreeAddr(t)
	cfg.AdminAddr = testutil.FreeAddr(t)
	cfg.Peers = []string{"n1=" + raftAddr}
	cfg.DataDir = filepath.Join(t.TempDir(), "n1")
	cfg.Bootstrap = true
	cfg.SnapshotThreshold = 5
	cfg.InsecureDev = true
	cfg.TLS.Enabled = false
	cfg.LogLevel = "warn"
	require.NoError(t, cfg.Validate())

	rt, err := NewNodeRuntime(RuntimeOptions{Config: cfg})
	require.NoError(t, err)
	require.NoError(t, rt.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, rt.Stop(ctx))
	})

	require.Eventually(t, func() bool {
		st, serr := rt.RaftNode().Status(context.Background())
		return serr == nil && st.Role == raft.RoleLeader
	}, 5*time.Second, 15*time.Millisecond)

	for i := range 10 {
		_, perr := rt.proposeAndApply(context.Background(), kv.Command{
			Type:  kv.CmdPut,
			Key:   fmt.Sprintf("k-%02d", i),
			Value: []byte("value"),
		})
		require.NoError(t, perr)
	}

	nonZeroSize := regexp.MustCompile(`(?m)^raftkv_snapshot_size_bytes [1-9]`)
	require.Eventually(t, func() bool {
		rec := httptest.NewRecorder()
		rt.metricsReg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		return nonZeroSize.MatchString(rec.Body.String())
	}, 5*time.Second, 20*time.Millisecond, "periodic snapshot did not update raftkv_snapshot_size_bytes")
}
