package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/pkg/client"
)

func TestObservabilityMetricsEndpointWithLSMEngineAndClientStats(t *testing.T) {
	t.Parallel()

	rt := startSingleNodeRuntime(t, "lsm")

	cl, err := client.New(client.Options{Addrs: []string{rt.ClientAddr()}})
	require.NoError(t, err)
	defer func() { require.NoError(t, cl.Close()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Generate enough writes across memtable rotations + scans to populate Raft, Storage, and Client stats.
	for i := range 25 {
		_, err = cl.Put(ctx, fmt.Sprintf("obs-key-%03d", i), []byte("0123456789abcdefghijklmnopqrstuvwxyz"))
		require.NoError(t, err)
	}
	_, err = cl.ScanPrefix(ctx, "obs-key-", client.ScanOptions{Limit: 10})
	require.NoError(t, err)

	st := cl.Stats()
	require.GreaterOrEqual(t, st.Requests, uint64(26))
	require.Zero(t, st.Errors)
	require.Positive(t, st.TotalLatencyNanos)

	httpClient := &http.Client{Timeout: 2 * time.Second}
	defer httpClient.CloseIdleConnections()

	var lastBody string
	require.Eventually(t, func() bool {
		resp, gerr := httpClient.Get("http://" + rt.AdminAddr() + "/metrics")
		if gerr != nil {
			return false
		}
		raw, rerr := io.ReadAll(resp.Body)
		if cerr := resp.Body.Close(); cerr != nil {
			return false
		}
		if rerr != nil || resp.StatusCode != http.StatusOK {
			return false
		}
		lastBody = string(raw)
		for _, want := range []string{
			"raftkv_raft_election_duration_seconds_count",
			"raftkv_raft_commit_index_lag",
			"raftkv_raft_applied_index_lag",
			"raftkv_storage_memtable_bytes",
			"raftkv_storage_disk_bytes",
			"raftkv_storage_wal_bytes",
			"raftkv_storage_sstables",
			"raftkv_kv_requests_total",
			"raftkv_kv_keys",
		} {
			if !strings.Contains(lastBody, want) {
				return false
			}
		}
		return true
	}, 5*time.Second, 100*time.Millisecond, "last /metrics output:\n%s", lastBody)
}
