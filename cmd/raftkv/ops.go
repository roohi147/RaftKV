package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/security"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/pkg/client"
)

func newVerifyBackupCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	var filePath string
	cmd := &cobra.Command{
		Use:   "verify-backup [snapshot-file]",
		Short: "Verify header, metadata, and CRC32C checksums of a snapshot backup file",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			target := strings.TrimSpace(filePath)
			if target == "" && len(args) == 1 {
				target = strings.TrimSpace(args[0])
			}
			if target == "" {
				return errors.New("snapshot file path required via -f/--file or positional argument")
			}
			snap, err := snapshot.LoadFile(target)
			if err != nil {
				return fmt.Errorf("backup verification failed for %s: %w", target, err)
			}
			payload := map[string]any{
				"valid":        true,
				"file":         target,
				"version":      snap.Header.Version,
				"index":        snap.Header.Index,
				"term":         snap.Header.Term,
				"member_count": len(snap.Header.Membership),
				"members":      snap.Header.Membership,
				"body_bytes":   len(snap.Body),
			}
			return writeResult(out, opts.jsonOutput, payload,
				"VALID file=%s version=%d index=%d term=%d members=%d body_bytes=%d\n",
				target, snap.Header.Version, snap.Header.Index, snap.Header.Term,
				len(snap.Header.Membership), len(snap.Body))
		},
	}
	cmd.Flags().StringVarP(&filePath, "file", "f", "", "snapshot backup file path")
	return cmd
}

func newStorageStatsCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "storage-stats",
		Short: "Inspect KV & LSM storage metrics from the target node's /metrics endpoint",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
			defer cancel()
			metrics, err := opts.scrapePrometheusPrefix(ctx, []string{"raftkv_storage_", "raftkv_kv_keys"})
			if err != nil {
				return err
			}
			return writeResult(out, opts.jsonOutput, metrics, "STORAGE_METRICS=%s\n", formatMetricMap(metrics))
		},
	}
}

func newSnapshotStatusCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "snapshot-status",
		Short: "Show snapshot size, transfer progress/resumes, and Raft commit/applied status",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
			defer cancel()
			snapMetrics, err := opts.scrapePrometheusPrefix(ctx, []string{"raftkv_snapshot_", "raftkv_raft_snapshot_"})
			if err != nil {
				return err
			}
			var st *raftkvv1.StatusResponse
			if statusErr := opts.withClient(func(cctx context.Context, c *client.Client) error {
				var sErr error
				st, sErr = c.Status(cctx, "")
				return sErr
			}); statusErr != nil {
				return statusErr
			}
			payload := map[string]any{
				"node_id":       st.GetNodeId(),
				"role":          st.GetRole(),
				"commit_index":  st.GetCommitIndex(),
				"applied_index": st.GetAppliedIndex(),
				"metrics":       snapMetrics,
			}
			return writeResult(out, opts.jsonOutput, payload,
				"NODE=%s ROLE=%s COMMIT=%d APPLIED=%d SNAPSHOT_METRICS=%s\n",
				st.GetNodeId(), st.GetRole(), st.GetCommitIndex(), st.GetAppliedIndex(), formatMetricMap(snapMetrics))
		},
	}
}

func newHealthCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "health",
		Short: "Check target node /healthz, /readyz, TLS cert status, and Raft leader visibility",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
			defer cancel()

			healthCode, healthBody, err := opts.adminHTTPGet(ctx, "/healthz", false)
			if err != nil {
				return err
			}
			readyCode, readyBody, rerr := opts.adminHTTPGet(ctx, "/readyz", false)
			if rerr != nil {
				return rerr
			}
			certCode, certBody, certErr := opts.adminHTTPGet(ctx, "/admin/certs", true)
			var certInfo any
			if certErr == nil && certCode == http.StatusOK {
				if jerr := json.Unmarshal(certBody, &certInfo); jerr != nil {
					certInfo = string(certBody)
				}
			}

			var healthMap, readyMap map[string]any
			if jerr := json.Unmarshal(healthBody, &healthMap); jerr != nil {
				healthMap = map[string]any{"raw": strings.TrimSpace(string(healthBody))}
			}
			if jerr := json.Unmarshal(readyBody, &readyMap); jerr != nil {
				readyMap = map[string]any{"raw": strings.TrimSpace(string(readyBody))}
			}

			payload := map[string]any{
				"admin_addr":   opts.adminAddr,
				"health_code":  healthCode,
				"health":       healthMap,
				"ready_code":   readyCode,
				"ready":        readyMap,
				"cert_status":  certInfo,
				"healthy":      healthCode == http.StatusOK,
				"ready_status": readyCode == http.StatusOK,
			}
			return writeResult(out, opts.jsonOutput, payload,
				"HEALTH=%d (%v) READY=%d (%v)\n",
				healthCode, healthMap["status"], readyCode, readyMap["status"])
		},
	}
}

func newReplicationStatusCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "replication-status",
		Short: "Inspect cluster leader, commit/applied lags, and per-follower replication lag",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			var st *raftkvv1.StatusResponse
			if err := opts.withClient(func(ctx context.Context, c *client.Client) error {
				var sErr error
				st, sErr = c.Status(ctx, "")
				return sErr
			}); err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
			defer cancel()
			lagMetrics, merr := opts.scrapePrometheusPrefix(ctx, []string{
				"raftkv_peer_replication_lag_entries",
				"raftkv_raft_commit_index_lag",
				"raftkv_raft_applied_index_lag",
			})
			if merr != nil {
				lagMetrics = map[string]float64{}
			}
			payload := map[string]any{
				"node_id":        st.GetNodeId(),
				"role":           st.GetRole(),
				"term":           st.GetTerm(),
				"leader_id":      st.GetLeaderId(),
				"commit_index":   st.GetCommitIndex(),
				"applied_index":  st.GetAppliedIndex(),
				"last_log_index": st.GetLastLogIndex(),
				"members":        st.GetMembers(),
				"lag_metrics":    lagMetrics,
			}
			return writeResult(out, opts.jsonOutput, payload,
				"LEADER=%s TERM=%d COMMIT=%d APPLIED=%d LAST_LOG=%d LAGS=%s\n",
				st.GetLeaderId(), st.GetTerm(), st.GetCommitIndex(), st.GetAppliedIndex(), st.GetLastLogIndex(), formatMetricMap(lagMetrics))
		},
	}
}

func newDiagnosticsCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "diagnostics",
		Short: "Collect comprehensive cluster status, readiness, TLS certs, storage, and security counters",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			var st *raftkvv1.StatusResponse
			if err := opts.withClient(func(ctx context.Context, c *client.Client) error {
				var sErr error
				st, sErr = c.Status(ctx, "")
				return sErr
			}); err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
			defer cancel()

			readyCode, readyBody, rerr := opts.adminHTTPGet(ctx, "/readyz", false)
			var readyObj any
			if rerr != nil {
				readyObj = rerr.Error()
			} else if len(readyBody) > 0 {
				if jerr := json.Unmarshal(readyBody, &readyObj); jerr != nil {
					readyObj = string(readyBody)
				}
			}
			metricsMap, merr := opts.scrapePrometheusPrefix(ctx, []string{"raftkv_"})
			if merr != nil {
				return merr
			}
			payload := map[string]any{
				"status":     st,
				"ready_code": readyCode,
				"ready":      readyObj,
				"metrics":    metricsMap,
			}
			return writeResult(out, opts.jsonOutput, payload,
				"DIAGNOSTICS node=%s role=%s term=%d leader=%s ready_code=%d metrics_collected=%d\n",
				st.GetNodeId(), st.GetRole(), st.GetTerm(), st.GetLeaderId(), readyCode, len(metricsMap))
		},
	}
}

func (o *cliOpts) resolveBearerToken() (string, error) {
	if strings.TrimSpace(o.token) != "" {
		return strings.TrimSpace(o.token), nil
	}
	if strings.TrimSpace(o.tokenFile) != "" {
		entries, err := security.ParseTokenFile(o.tokenFile)
		if err != nil {
			return "", err
		}
		return entries[0].Token, nil
	}
	return "", nil
}

func (o *cliOpts) adminHTTPGet(ctx context.Context, path string, includeToken bool) (int, []byte, error) {
	if strings.TrimSpace(o.adminAddr) == "" {
		return 0, nil, errors.New("admin endpoint required via --admin-addr")
	}
	url := "http://" + strings.TrimPrefix(strings.TrimPrefix(o.adminAddr, "http://"), "https://") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, nil, err
	}
	if includeToken {
		tok, terr := o.resolveBearerToken()
		if terr != nil {
			return 0, nil, terr
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}
	httpClient := &http.Client{Timeout: o.timeout}
	defer httpClient.CloseIdleConnections()
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("request %s: %w", url, err)
	}
	body, rerr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	cerr := resp.Body.Close()
	if err := errors.Join(rerr, cerr); err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, body, nil
}

func (o *cliOpts) scrapePrometheusPrefix(ctx context.Context, prefixes []string) (map[string]float64, error) {
	code, body, err := o.adminHTTPGet(ctx, "/metrics", true)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("/metrics returned HTTP %d: %s", code, strings.TrimSpace(string(body)))
	}
	out := make(map[string]float64)
	scanner := bufio.NewScanner(strings.NewReader(string(body)))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		metricName := fields[0]
		matched := false
		for _, p := range prefixes {
			if strings.HasPrefix(metricName, p) {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		val, perr := strconv.ParseFloat(fields[len(fields)-1], 64)
		if perr != nil {
			continue
		}
		out[metricName] = val
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func formatMetricMap(m map[string]float64) string {
	if len(m) == 0 {
		return "(none)"
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, min(len(keys), 8))
	for i, k := range keys {
		if i >= 8 {
			parts = append(parts, fmt.Sprintf("...(+%d more)", len(keys)-i))
			break
		}
		parts = append(parts, fmt.Sprintf("%s=%g", k, m[k]))
	}
	return strings.Join(parts, " ")
}
