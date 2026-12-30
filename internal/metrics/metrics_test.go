package metrics

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/roohi147/raftkv/internal/storage"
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
	r.SetIndexLags(15, 12, 11)
	r.ObserveElectionDuration(35 * time.Millisecond)
	r.IncAppendEntriesFailure("timeout")
	r.SetSnapshotSize(4096)
	r.SetSnapshotTransferProgress("n2", 0.5)
	r.ObserveSnapshotTransfer("n2", 2048, true, 120*time.Millisecond, false)
	r.ObserveSnapshotTransfer("n3", 512, false, 20*time.Millisecond, true)
	r.UpdateStorageStats(storage.EngineStats{
		Engine:             "lsm",
		KeysApprox:         42,
		MemtableBytes:      1024,
		ImmutableMemtables: 1,
		SSTableCount:       3,
		Level0Tables:       2,
		Level1Tables:       1,
		DiskBytes:          8192,
		WALBytes:           2048,
		Compactions:        2,
		CompactionBytesIn:  4096,
		CompactionBytesOut: 2048,
		CompactionNanos:    5000000,
		BloomLookups:       100,
		BloomNegatives:     85,
		BloomFalsePos:      1,
	})
	// Second update checks monotonic delta handling (compactions delta +1).
	r.UpdateStorageStats(storage.EngineStats{
		Engine:      "lsm",
		Compactions: 3,
	})
	r.IncSecurityDenial("rate_limited")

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
		"raftkv_raft_commit_index_lag",
		"raftkv_raft_applied_index_lag",
		"raftkv_raft_leader_changes_total",
		"raftkv_raft_elections_total",
		"raftkv_raft_election_duration_seconds",
		"raftkv_raft_append_entries_duration_seconds",
		"raftkv_raft_append_entries_failures_total",
		"raftkv_raft_snapshot_duration_seconds",
		"raftkv_snapshot_size_bytes",
		"raftkv_snapshot_transfer_bytes_total",
		"raftkv_snapshot_transfer_resumes_total",
		"raftkv_snapshot_transfer_failures_total",
		"raftkv_snapshot_transfer_duration_seconds",
		"raftkv_snapshot_transfer_progress_ratio",
		"raftkv_wal_fsync_duration_seconds",
		"raftkv_kv_requests_total",
		"raftkv_kv_request_duration_seconds",
		"raftkv_kv_keys",
		"raftkv_peer_replication_lag_entries",
		"raftkv_storage_memtable_bytes",
		"raftkv_storage_immutable_memtables",
		"raftkv_storage_sstables",
		"raftkv_storage_disk_bytes",
		"raftkv_storage_wal_bytes",
		"raftkv_storage_compactions_total 3",
		"raftkv_storage_compaction_duration_seconds_total",
		"raftkv_storage_compaction_bytes_read_total",
		"raftkv_storage_compaction_bytes_written_total",
		"raftkv_storage_bloom_lookups_total",
		"raftkv_storage_bloom_negatives_total",
		"raftkv_storage_bloom_false_positives_total",
		"raftkv_storage_bloom_effectiveness_ratio",
		"raftkv_security_failures_total",
	}
	for _, metric := range expected {
		require.Contains(t, body, metric)
	}
}
