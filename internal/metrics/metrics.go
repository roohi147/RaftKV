// Package metrics defines isolated per-node Prometheus metrics for RaftKV.
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry holds all Prometheus collectors for a single RaftKV node without
// mutating global registries.
type Registry struct {
	reg *prometheus.Registry

	raftTerm           prometheus.Gauge
	raftRole           *prometheus.GaugeVec
	raftCommitIndex    prometheus.Gauge
	raftAppliedIndex   prometheus.Gauge
	raftLeaderChanges  prometheus.Counter
	raftElections      prometheus.Counter
	appendEntriesDur   prometheus.Histogram
	snapshotDur        prometheus.Histogram
	walFsyncDur        prometheus.Histogram
	kvRequests         *prometheus.CounterVec
	kvRequestDur       *prometheus.HistogramVec
	kvKeys             prometheus.Gauge
	peerReplicationLag *prometheus.GaugeVec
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
		appendEntriesDur: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "raftkv",
			Name:      "raft_append_entries_duration_seconds",
			Help:      "Duration of outbound AppendEntries RPCs in seconds.",
			Buckets:   prometheus.DefBuckets,
		}),
		snapshotDur: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "raftkv",
			Name:      "raft_snapshot_duration_seconds",
			Help:      "Duration of local snapshot persistence and WAL compaction.",
			Buckets:   prometheus.DefBuckets,
		}),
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
	}

	reg.MustRegister(
		r.raftTerm,
		r.raftRole,
		r.raftCommitIndex,
		r.raftAppliedIndex,
		r.raftLeaderChanges,
		r.raftElections,
		r.appendEntriesDur,
		r.snapshotDur,
		r.walFsyncDur,
		r.kvRequests,
		r.kvRequestDur,
		r.kvKeys,
		r.peerReplicationLag,
	)

	// Initialize role series to 0 so dashboards always see all role labels.
	r.SetRole("follower")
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

// IncLeaderChanges increments raftkv_raft_leader_changes_total.
func (r *Registry) IncLeaderChanges() {
	r.raftLeaderChanges.Inc()
}

// IncElections increments raftkv_raft_elections_total.
func (r *Registry) IncElections() {
	r.raftElections.Inc()
}

// ObserveAppendEntries records an AppendEntries RPC latency sample.
func (r *Registry) ObserveAppendEntries(d time.Duration) {
	r.appendEntriesDur.Observe(d.Seconds())
}

// ObserveSnapshot records a snapshot creation/compaction duration sample.
func (r *Registry) ObserveSnapshot(d time.Duration) {
	r.snapshotDur.Observe(d.Seconds())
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
