package metrics

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestRegistryExposesAllMetrics(t *testing.T) {
	t.Parallel()

	r := NewRegistry()
	r.SetTerm(4)
	r.SetRole("leader")
	r.SetCommitIndex(12)
	r.SetAppliedIndex(11)
	r.IncLeaderChanges()
	r.IncElections()
	r.ObserveAppendEntries(2 * time.Millisecond)
	r.ObserveSnapshot(15 * time.Millisecond)
	r.ObserveWALFsync(500 * time.Microsecond)
	r.ObserveKVRequest("Put", "OK", 3*time.Millisecond)
	r.SetKVKeys(42)
	r.SetPeerReplicationLag("n2", 1)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	r.Handler().ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)

	body := rec.Body.String()
	expected := []string{
		"raftkv_raft_term",
		"raftkv_raft_role",
		"raftkv_raft_commit_index",
		"raftkv_raft_applied_index",
		"raftkv_raft_leader_changes_total",
		"raftkv_raft_elections_total",
		"raftkv_raft_append_entries_duration_seconds",
		"raftkv_raft_snapshot_duration_seconds",
		"raftkv_wal_fsync_duration_seconds",
		"raftkv_kv_requests_total",
		"raftkv_kv_request_duration_seconds",
		"raftkv_kv_keys",
		"raftkv_peer_replication_lag_entries",
	}
	for _, metric := range expected {
		require.Contains(t, body, metric)
	}
}
