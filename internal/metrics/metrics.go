// Package metrics defines isolated per-node Prometheus metrics for RaftKV.
package metrics

import (
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/roohi147/raftkv/internal/storage"
)

// Registry holds all Prometheus collectors for a single RaftKV node without
// mutating global registries.
type Registry struct {
	reg *prometheus.Registry

	raftTerm            prometheus.Gauge
	raftRole            *prometheus.GaugeVec
	raftCommitIndex     prometheus.Gauge
	raftAppliedIndex    prometheus.Gauge
	raftCommitLag       prometheus.Gauge
	raftAppliedLag      prometheus.Gauge
	raftLeaderChanges   prometheus.Counter
	raftElections       prometheus.Counter
	raftElectionDur     prometheus.Histogram
	appendEntriesDur    prometheus.Histogram
	appendEntriesFail   *prometheus.CounterVec
	snapshotDur         prometheus.Histogram
	snapshotSizeBytes   prometheus.Gauge
	snapXferBytesTotal  prometheus.Counter
	snapXferResumes     prometheus.Counter
	snapXferFailures    prometheus.Counter
	snapXferDur         prometheus.Histogram
	snapXferProgress    *prometheus.GaugeVec
	walFsyncDur         prometheus.Histogram
	kvRequests          *prometheus.CounterVec
	kvRequestDur        *prometheus.HistogramVec
	kvKeys              prometheus.Gauge
	peerReplicationLag  *prometheus.GaugeVec
	storageMemtable     prometheus.Gauge
	storageImmutables   prometheus.Gauge
	storageSSTables     *prometheus.GaugeVec
	storageDiskBytes    prometheus.Gauge
	storageWALBytes     prometheus.Gauge
	storageCompactions  prometheus.Counter
	storageCompactDur   prometheus.Counter
	storageCompactRead  prometheus.Counter
	storageCompactWrite prometheus.Counter
	storageBloomLookups prometheus.Counter
	storageBloomNegs    prometheus.Counter
	storageBloomFP      prometheus.Counter
	storageBloomEff     prometheus.Gauge
	securityFailures    *prometheus.CounterVec

	mu                 sync.Mutex
	prevCompactions    uint64
	prevCompactNanos   int64
	prevCompactIn      uint64
	prevCompactOut     uint64
	prevBloomLookups   uint64
	prevBloomNegs      uint64
	prevBloomFalsePos  uint64
	lastCompactStarted bool
}

// NewRegistry creates and registers all RaftKV Prometheus metrics on an
// isolated registry.
func NewRegistry() *Registry {
	reg := prometheus.NewRegistry()

	r := &Registry{
		reg: reg,
		raftTerm: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "raft_term",
			Help:      "Current Raft term of this node.",
		}),
		raftRole: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "raft_role",
			Help:      "One-hot gauge indicating active Raft role.",
		}, []string{"role"}),
		raftCommitIndex: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "raft_commit_index",
			Help:      "Highest known committed Raft log index.",
		}),
		raftAppliedIndex: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "raft_applied_index",
			Help:      "Highest Raft log index applied to the KV state machine.",
		}),
		raftCommitLag: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "raft_commit_index_lag",
			Help:      "Number of log entries between last_log_index and commit_index.",
		}),
		raftAppliedLag: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "raft_applied_index_lag",
			Help:      "Number of committed entries waiting to be applied to state machine.",
		}),
		raftLeaderChanges: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "raft_leader_changes_total",
			Help:      "Total observed leader transitions.",
		}),
		raftElections: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "raft_elections_total",
			Help:      "Total real Raft elections started by this node.",
		}),
		raftElectionDur: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "raftkv",
			Name:      "raft_election_duration_seconds",
			Help:      "Duration from election start until leader win in seconds.",
			Buckets:   []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
		}),
		appendEntriesDur: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "raftkv",
			Name:      "raft_append_entries_duration_seconds",
			Help:      "Duration of outbound AppendEntries RPCs in seconds.",
			Buckets:   prometheus.DefBuckets,
		}),
		appendEntriesFail: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "raft_append_entries_failures_total",
			Help:      "Failed or rejected AppendEntries RPC responses observed by leader.",
		}, []string{"reason"}),
		snapshotDur: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "raftkv",
			Name:      "raft_snapshot_duration_seconds",
			Help:      "Duration of local snapshot persistence and WAL compaction.",
			Buckets:   prometheus.DefBuckets,
		}),
		snapshotSizeBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "snapshot_size_bytes",
			Help:      "Size in bytes of the most recently persisted snapshot.",
		}),
		snapXferBytesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "snapshot_transfer_bytes_total",
			Help:      "Total snapshot payload bytes transmitted via InstallSnapshot.",
		}),
		snapXferResumes: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "snapshot_transfer_resumes_total",
			Help:      "Total InstallSnapshot transfers resumed from non-zero staged offset.",
		}),
		snapXferFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "snapshot_transfer_failures_total",
			Help:      "Total InstallSnapshot transfers that failed.",
		}),
		snapXferDur: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "raftkv",
			Name:      "snapshot_transfer_duration_seconds",
			Help:      "End-to-end duration of InstallSnapshot RPC transfers.",
			Buckets:   []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
		}),
		snapXferProgress: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "snapshot_transfer_progress_ratio",
			Help:      "Latest outbound InstallSnapshot completion ratio (0..1) per peer.",
		}, []string{"peer"}),
		walFsyncDur: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "raftkv",
			Name:      "wal_fsync_duration_seconds",
			Help:      "Duration of WAL fsync system calls in seconds.",
			Buckets:   []float64{0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1},
		}),
		kvRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "kv_requests_total",
			Help:      "Total gRPC requests handled by KV and Admin services.",
		}, []string{"op", "code"}),
		kvRequestDur: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "raftkv",
			Name:      "kv_request_duration_seconds",
			Help:      "End-to-end duration of gRPC KV and Admin requests.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"op"}),
		kvKeys: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "kv_keys",
			Help:      "Number of keys currently stored in the KV state machine.",
		}),
		peerReplicationLag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "peer_replication_lag_entries",
			Help:      "Number of log entries a follower trails the leader.",
		}, []string{"peer"}),
		storageMemtable: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "storage_memtable_bytes",
			Help:      "Current active storage memtable size in bytes.",
		}),
		storageImmutables: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "storage_immutable_memtables",
			Help:      "Number of queued immutable memtables awaiting flush.",
		}),
		storageSSTables: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "storage_sstables",
			Help:      "Current number of active SSTable files per level.",
		}, []string{"level"}),
		storageDiskBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "storage_disk_bytes",
			Help:      "Total storage SSTable bytes on disk.",
		}),
		storageWALBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "storage_wal_bytes",
			Help:      "Current storage engine WAL bytes on disk.",
		}),
		storageCompactions: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "storage_compactions_total",
			Help:      "Total completed LSM compaction runs.",
		}),
		storageCompactDur: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "storage_compaction_duration_seconds_total",
			Help:      "Cumulative time spent executing LSM compactions in seconds.",
		}),
		storageCompactRead: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "storage_compaction_bytes_read_total",
			Help:      "Cumulative input SSTable bytes read by LSM compaction.",
		}),
		storageCompactWrite: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "storage_compaction_bytes_written_total",
			Help:      "Cumulative output SSTable bytes written by LSM compaction.",
		}),
		storageBloomLookups: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "storage_bloom_lookups_total",
			Help:      "Total SSTable Bloom filter lookups performed.",
		}),
		storageBloomNegs: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "storage_bloom_negatives_total",
			Help:      "Total SSTable reads skipped by negative Bloom filter checks.",
		}),
		storageBloomFP: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "storage_bloom_false_positives_total",
			Help:      "Total positive Bloom filter checks that did not find the key.",
		}),
		storageBloomEff: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "raftkv",
			Name:      "storage_bloom_effectiveness_ratio",
			Help:      "Fraction of SSTable Bloom lookups resulting in a definitive negative skip.",
		}),
		securityFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "raftkv",
			Name:      "security_failures_total",
			Help:      "Total security denials by outcome (denied, rate_limited, concurrency_limited).",
		}, []string{"outcome"}),
	}

	reg.MustRegister(
		r.raftTerm,
		r.raftRole,
		r.raftCommitIndex,
		r.raftAppliedIndex,
		r.raftCommitLag,
		r.raftAppliedLag,
		r.raftLeaderChanges,
		r.raftElections,
		r.raftElectionDur,
		r.appendEntriesDur,
		r.appendEntriesFail,
		r.snapshotDur,
		r.snapshotSizeBytes,
		r.snapXferBytesTotal,
		r.snapXferResumes,
		r.snapXferFailures,
		r.snapXferDur,
		r.snapXferProgress,
		r.walFsyncDur,
		r.kvRequests,
		r.kvRequestDur,
		r.kvKeys,
		r.peerReplicationLag,
		r.storageMemtable,
		r.storageImmutables,
		r.storageSSTables,
		r.storageDiskBytes,
		r.storageWALBytes,
		r.storageCompactions,
		r.storageCompactDur,
		r.storageCompactRead,
		r.storageCompactWrite,
		r.storageBloomLookups,
		r.storageBloomNegs,
		r.storageBloomFP,
		r.storageBloomEff,
		r.securityFailures,
	)

	// Initialize role and level series to 0 so dashboards always see defined labels.
	r.SetRole("follower")
	r.storageSSTables.WithLabelValues("0").Set(0)
	r.storageSSTables.WithLabelValues("1").Set(0)
	return r
}

// Handler returns an HTTP handler serving Prometheus metrics text format.
func (r *Registry) Handler() http.Handler {
	return promhttp.HandlerFor(r.reg, promhttp.HandlerOpts{})
}

// SetTerm updates raftkv_raft_term.
func (r *Registry) SetTerm(term uint64) {
	r.raftTerm.Set(float64(term))
}

// SetRole sets the active raftkv_raft_role gauge to 1 and all others to 0.
func (r *Registry) SetRole(active string) {
	for _, role := range []string{"follower", "pre-candidate", "candidate", "leader"} {
		val := 0.0
		if role == active {
			val = 1.0
		}
		r.raftRole.WithLabelValues(role).Set(val)
	}
}

// SetCommitIndex updates raftkv_raft_commit_index.
func (r *Registry) SetCommitIndex(idx uint64) {
	r.raftCommitIndex.Set(float64(idx))
}

// SetAppliedIndex updates raftkv_raft_applied_index.
func (r *Registry) SetAppliedIndex(idx uint64) {
	r.raftAppliedIndex.Set(float64(idx))
}

// SetIndexLags updates raftkv_raft_commit_index_lag and raftkv_raft_applied_index_lag.
func (r *Registry) SetIndexLags(lastLogIdx, commitIdx, appliedIdx uint64) {
	var commitLag, appliedLag uint64
	if lastLogIdx > commitIdx {
		commitLag = lastLogIdx - commitIdx
	}
	if commitIdx > appliedIdx {
		appliedLag = commitIdx - appliedIdx
	}
	r.raftCommitLag.Set(float64(commitLag))
	r.raftAppliedLag.Set(float64(appliedLag))
}

// IncLeaderChanges increments raftkv_raft_leader_changes_total.
func (r *Registry) IncLeaderChanges() {
	r.raftLeaderChanges.Inc()
}

// IncElections increments raftkv_raft_elections_total.
func (r *Registry) IncElections() {
	r.raftElections.Inc()
}

// ObserveElectionDuration records an election-to-leader duration sample.
func (r *Registry) ObserveElectionDuration(d time.Duration) {
	if d < 0 {
		return
	}
	r.raftElectionDur.Observe(d.Seconds())
}

// ObserveAppendEntries records an AppendEntries RPC latency sample.
func (r *Registry) ObserveAppendEntries(d time.Duration) {
	r.appendEntriesDur.Observe(d.Seconds())
}

// IncAppendEntriesFailure increments raftkv_raft_append_entries_failures_total{reason}.
func (r *Registry) IncAppendEntriesFailure(reason string) {
	switch reason {
	case "transport", "timeout", "rejected":
	default:
		reason = "other"
	}
	r.appendEntriesFail.WithLabelValues(reason).Inc()
}

// ObserveSnapshot records a snapshot creation/compaction duration sample.
func (r *Registry) ObserveSnapshot(d time.Duration) {
	r.snapshotDur.Observe(d.Seconds())
}

// SetSnapshotSize updates raftkv_snapshot_size_bytes.
func (r *Registry) SetSnapshotSize(sizeBytes int64) {
	if sizeBytes >= 0 {
		r.snapshotSizeBytes.Set(float64(sizeBytes))
	}
}

// SetSnapshotTransferProgress updates progress ratio (0..1) for an outbound peer snapshot transfer.
func (r *Registry) SetSnapshotTransferProgress(peer string, ratio float64) {
	if ratio < 0 {
		ratio = 0
	} else if ratio > 1 {
		ratio = 1
	}
	r.snapXferProgress.WithLabelValues(peer).Set(ratio)
}

// ObserveSnapshotTransfer records completed/failed InstallSnapshot transfer telemetry.
func (r *Registry) ObserveSnapshotTransfer(peer string, sentBytes int64, resumed bool, dur time.Duration, failed bool) {
	if sentBytes > 0 {
		r.snapXferBytesTotal.Add(float64(sentBytes))
	}
	if resumed {
		r.snapXferResumes.Inc()
	}
	if failed {
		r.snapXferFailures.Inc()
	} else {
		r.snapXferProgress.WithLabelValues(peer).Set(1.0)
	}
	if dur >= 0 {
		r.snapXferDur.Observe(dur.Seconds())
	}
}

// ObserveWALFsync records a WAL fsync latency sample.
func (r *Registry) ObserveWALFsync(d time.Duration) {
	r.walFsyncDur.Observe(d.Seconds())
}

// ObserveKVRequest records a completed KV/Admin gRPC request.
func (r *Registry) ObserveKVRequest(op, code string, d time.Duration) {
	r.kvRequests.WithLabelValues(op, code).Inc()
	r.kvRequestDur.WithLabelValues(op).Observe(d.Seconds())
}

// SetKVKeys updates raftkv_kv_keys.
func (r *Registry) SetKVKeys(count int) {
	r.kvKeys.Set(float64(count))
}

// SetPeerReplicationLag updates raftkv_peer_replication_lag_entries for peer.
func (r *Registry) SetPeerReplicationLag(peer string, lag uint64) {
	r.peerReplicationLag.WithLabelValues(peer).Set(float64(lag))
}

// UpdateStorageStats publishes storage engine capacity, compaction, and Bloom telemetry.
func (r *Registry) UpdateStorageStats(st storage.EngineStats) {
	r.storageMemtable.Set(float64(st.MemtableBytes))
	r.storageImmutables.Set(float64(st.ImmutableMemtables))
	r.storageSSTables.WithLabelValues("0").Set(float64(st.Level0Tables))
	r.storageSSTables.WithLabelValues("1").Set(float64(st.Level1Tables))
	if st.SSTableCount > st.Level0Tables+st.Level1Tables {
		other := st.SSTableCount - st.Level0Tables - st.Level1Tables
		r.storageSSTables.WithLabelValues(strconv.Itoa(2)).Set(float64(other))
	}
	r.storageDiskBytes.Set(float64(st.DiskBytes))
	r.storageWALBytes.Set(float64(st.WALBytes))

	if st.BloomLookups > 0 {
		r.storageBloomEff.Set(float64(st.BloomNegatives) / float64(st.BloomLookups))
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.lastCompactStarted {
		r.lastCompactStarted = true
	}
	if st.Compactions > r.prevCompactions {
		r.storageCompactions.Add(float64(st.Compactions - r.prevCompactions))
		r.prevCompactions = st.Compactions
	}
	if st.CompactionNanos > r.prevCompactNanos {
		r.storageCompactDur.Add(float64(st.CompactionNanos-r.prevCompactNanos) / 1e9)
		r.prevCompactNanos = st.CompactionNanos
	}
	if st.CompactionBytesIn > r.prevCompactIn {
		r.storageCompactRead.Add(float64(st.CompactionBytesIn - r.prevCompactIn))
		r.prevCompactIn = st.CompactionBytesIn
	}
	if st.CompactionBytesOut > r.prevCompactOut {
		r.storageCompactWrite.Add(float64(st.CompactionBytesOut - r.prevCompactOut))
		r.prevCompactOut = st.CompactionBytesOut
	}
	if st.BloomLookups > r.prevBloomLookups {
		r.storageBloomLookups.Add(float64(st.BloomLookups - r.prevBloomLookups))
		r.prevBloomLookups = st.BloomLookups
	}
	if st.BloomNegatives > r.prevBloomNegs {
		r.storageBloomNegs.Add(float64(st.BloomNegatives - r.prevBloomNegs))
		r.prevBloomNegs = st.BloomNegatives
	}
	if st.BloomFalsePos > r.prevBloomFalsePos {
		r.storageBloomFP.Add(float64(st.BloomFalsePos - r.prevBloomFalsePos))
		r.prevBloomFalsePos = st.BloomFalsePos
	}
}

// IncSecurityDenial increments raftkv_security_failures_total{outcome}.
func (r *Registry) IncSecurityDenial(outcome string) {
	switch outcome {
	case "denied", "rate_limited", "concurrency_limited":
	default:
		outcome = "denied"
	}
	r.securityFailures.WithLabelValues(outcome).Inc()
}
