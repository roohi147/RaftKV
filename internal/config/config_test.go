package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestConfigPrecedenceFlagsOverEnvOverYAMLOverDefaults(t *testing.T) {
	t.Parallel()

	yamlPath := filepath.Join(t.TempDir(), "node.yaml")
	yamlContent := `
node_id: yaml-node
raft_addr: 127.0.0.1:7101
client_addr: 127.0.0.1:8101
admin_addr: 127.0.0.1:9101
peers:
  - n1=127.0.0.1:7101
  - n2=127.0.0.1:7102
bootstrap: true
fsync: batch
heartbeat_interval: 40ms
election_timeout_min: 200ms
election_timeout_max: 400ms
tls:
  enabled: true
  ca_file: /etc/ca.pem
  cert_file: /etc/cert.pem
  key_file: /etc/key.pem
`
	require.NoError(t, os.WriteFile(yamlPath, []byte(yamlContent), 0o600))

	env := map[string]string{
		"RAFTKV_NODE_ID":     "env-node",
		"RAFTKV_CLIENT_ADDR": "127.0.0.1:8201",
		"RAFTKV_FSYNC":       "always",
	}
	getenv := func(k string) string { return env[k] }

	args := []string{
		"--config", yamlPath,
		"--node-id", "flag-node",
		"--insecure-dev",
		"--log-format", "text",
	}

	cfg, err := Load(args, getenv)
	require.NoError(t, err)

	// Flag beats env, YAML, default.
	require.Equal(t, "flag-node", cfg.NodeID)
	require.Equal(t, "text", cfg.LogFormat)
	require.True(t, cfg.InsecureDev)
	require.False(t, cfg.TLS.Enabled)

	// Env beats YAML and default.
	require.Equal(t, "127.0.0.1:8201", cfg.ClientAddr)
	require.Equal(t, "always", cfg.Fsync)

	// YAML beats default.
	require.Equal(t, "127.0.0.1:7101", cfg.RaftAddr)
	require.True(t, cfg.Bootstrap)
	require.Equal(t, 40*time.Millisecond, cfg.HeartbeatInterval)
	require.Len(t, cfg.ParsedPeers, 2)

	// Default computed from resolved node_id.
	require.Equal(t, filepath.Join("data", "flag-node"), cfg.DataDir)
	require.Equal(t, DefaultMaxAppendEntries, cfg.MaxAppendEntries)
}

func TestConfigValidationFailures(t *testing.T) {
	t.Parallel()

	baseArgs := []string{"--node-id", "n1", "--insecure-dev"}

	cases := []struct {
		name string
		args []string
		env  map[string]string
		want string
	}{
		{
			name: "missing node_id",
			args: []string{"--insecure-dev"},
			want: "node_id is required",
		},
		{
			name: "election timeout below 5x heartbeat",
			args: append(baseArgs, "--heartbeat-interval", "100ms", "--election-timeout-min", "400ms"),
			want: "5x heartbeat_interval",
		},
		{
			name: "election max less than min",
			args: append(baseArgs, "--election-timeout-min", "400ms", "--election-timeout-max", "350ms"),
			want: "election_timeout_max",
		},
		{
			name: "invalid fsync policy",
			args: append(baseArgs, "--fsync", "never"),
			want: "fsync must be",
		},
		{
			name: "tls disabled without insecure-dev",
			args: []string{"--node-id", "n1", "--tls-enabled=false"},
			want: "--insecure-dev",
		},
		{
			name: "tls enabled missing cert files",
			args: []string{"--node-id", "n1"},
			want: "tls.ca_file",
		},
		{
			name: "bootstrap requires peers",
			args: append(baseArgs, "--bootstrap"),
			want: "peers are required",
		},
		{
			name: "malformed peer string",
			args: append(baseArgs, "--peers", "n1-bad-format"),
			want: "invalid peer",
		},
		{
			name: "duplicate peer ids",
			args: append(baseArgs, "--peers", "n1=127.0.0.1:7001,n1=127.0.0.1:7002"),
			want: "duplicate peer id",
		},
		{
			name: "invalid log level",
			args: append(baseArgs, "--log-level", "verbose"),
			want: "invalid log_level",
		},
		{
			name: "invalid log format",
			args: append(baseArgs, "--log-format", "xml"),
			want: "invalid log_format",
		},
		{
			name: "invalid env duration",
			args: baseArgs,
			env:  map[string]string{"RAFTKV_HEARTBEAT_INTERVAL": "notaduration"},
			want: "RAFTKV_HEARTBEAT_INTERVAL",
		},
		{
			name: "invalid raft_rpc_timeout",
			args: append(append([]string(nil), baseArgs...), "--raft-rpc-timeout", "0s"),
			want: "raft_rpc_timeout must be > 0",
		},
		{
			name: "invalid client_peers",
			args: append(append([]string(nil), baseArgs...), "--client-peers", "n1-missing-equals"),
			want: "client_peers",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := Load(tc.args, func(k string) string { return tc.env[k] })
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestConfigClientPeersAndRaftRPCTimeout(t *testing.T) {
	t.Parallel()

	cfg, err := Load([]string{
		"--node-id", "n1",
		"--insecure-dev",
		"--client-peers", "n1=127.0.0.1:8001,n2=127.0.0.1:8002",
		"--raft-rpc-timeout", "150ms",
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 150*time.Millisecond, cfg.RaftRPCTimeout)
	require.Equal(t, []Peer{
		{ID: "n1", Addr: "127.0.0.1:8001"},
		{ID: "n2", Addr: "127.0.0.1:8002"},
	}, cfg.ParsedClientPeers)
}

func TestConfigAppendLimitsAndTimeouts(t *testing.T) {
	t.Parallel()

	// Defaults + derived gRPC limits.
	cfgDef, err := Load([]string{"--node-id", "n1", "--insecure-dev"}, nil)
	require.NoError(t, err)
	require.Equal(t, DefaultMaxAppendBytes, cfgDef.MaxAppendBytes)
	require.Equal(t, DefaultRaftAppendTimeout, cfgDef.RaftAppendTimeout)
	require.GreaterOrEqual(t, cfgDef.ClientGRPCMaxMessageBytes(), 2*DefaultMaxValueBytes+DefaultMaxKeyBytes)
	require.GreaterOrEqual(t, cfgDef.PeerGRPCMaxMessageBytes(), cfgDef.MaxAppendBytes)
	require.GreaterOrEqual(t, cfgDef.PeerGRPCMaxMessageBytes(), cfgDef.ClientGRPCMaxMessageBytes())

	// YAML -> env -> flag precedence for max_append_bytes and raft_append_timeout.
	yamlPath := filepath.Join(t.TempDir(), "node.yaml")
	require.NoError(t, os.WriteFile(yamlPath, []byte(`
node_id: n1
max_append_bytes: 524288
raft_append_timeout: 3s
`), 0o600))

	cfgEnv, err := Load(
		[]string{"--config", yamlPath, "--insecure-dev"},
		func(k string) string {
			if k == "RAFTKV_MAX_APPEND_BYTES" {
				return "2097152"
			}
			if k == "RAFTKV_RAFT_APPEND_TIMEOUT" {
				return "4s"
			}
			return ""
		},
	)
	require.NoError(t, err)
	require.Equal(t, 2097152, cfgEnv.MaxAppendBytes)
	require.Equal(t, 4*time.Second, cfgEnv.RaftAppendTimeout)

	cfgFlag, err := Load(
		[]string{"--config", yamlPath, "--insecure-dev", "--max-append-bytes", "65536", "--raft-append-timeout", "1500ms"},
		func(string) string { return "" },
	)
	require.NoError(t, err)
	require.Equal(t, 65536, cfgFlag.MaxAppendBytes)
	require.Equal(t, 1500*time.Millisecond, cfgFlag.RaftAppendTimeout)

	// Invalid values rejected.
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--node-id", "n1", "--insecure-dev", "--max-append-bytes", "0"}, "max_append_bytes must be > 0"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--raft-append-timeout", "0s"}, "raft_append_timeout must be > 0"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--snapshot-progress-timeout", "0s"}, "snapshot_progress_timeout must be > 0"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--snapshot-install-timeout", "0s"}, "snapshot_install_timeout must be > 0"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--max-value-bytes", "1073741824"}, "exceed maximum gRPC frame size"},
	} {
		_, loadErr := Load(tc.args, nil)
		require.Error(t, loadErr)
		require.Contains(t, loadErr.Error(), tc.want)
	}

	// Snapshot timeout defaults and env/flag overrides.
	require.Equal(t, DefaultSnapshotProgressTimeout, cfgDef.SnapshotProgressTimeout)
	require.Equal(t, DefaultSnapshotInstallTimeout, cfgDef.SnapshotInstallTimeout)

	cfgSnap, err := Load(
		[]string{"--node-id", "n1", "--insecure-dev", "--snapshot-install-timeout", "90s"},
		func(k string) string {
			if k == "RAFTKV_SNAPSHOT_PROGRESS_TIMEOUT" {
				return "15s"
			}
			return ""
		},
	)
	require.NoError(t, err)
	require.Equal(t, 15*time.Second, cfgSnap.SnapshotProgressTimeout)
	require.Equal(t, 90*time.Second, cfgSnap.SnapshotInstallTimeout)
}

func TestConfigStorageEngineSettings(t *testing.T) {
	t.Parallel()

	cfgDef, err := Load([]string{"--node-id", "n1", "--insecure-dev"}, nil)
	require.NoError(t, err)
	require.Equal(t, DefaultStorageEngine, cfgDef.StorageEngine)
	require.Equal(t, DefaultLSMMemtableBytes, cfgDef.LSMMemtableBytes)
	require.Equal(t, DefaultLSMCompactionTrigger, cfgDef.LSMCompactionTrigger)
	require.InDelta(t, DefaultLSMBloomFPRate, cfgDef.LSMBloomFPRate, 1e-9)
	require.Equal(t, DefaultLSMSyncWAL, cfgDef.LSMSyncWAL)

	yamlPath := filepath.Join(t.TempDir(), "lsm.yaml")
	require.NoError(t, os.WriteFile(yamlPath, []byte(`
node_id: n1
storage_engine: lsm
lsm_memtable_bytes: 1048576
lsm_compaction_trigger: 3
lsm_bloom_fp_rate: 0.02
lsm_sync_wal: false
`), 0o600))

	cfgEnv, err := Load(
		[]string{"--config", yamlPath, "--insecure-dev"},
		func(k string) string {
			if k == "RAFTKV_LSM_MEMTABLE_BYTES" {
				return "2097152"
			}
			if k == "RAFTKV_LSM_SYNC_WAL" {
				return "true"
			}
			return ""
		},
	)
	require.NoError(t, err)
	require.Equal(t, "lsm", cfgEnv.StorageEngine)
	require.Equal(t, int64(2097152), cfgEnv.LSMMemtableBytes)
	require.Equal(t, 3, cfgEnv.LSMCompactionTrigger)
	require.InDelta(t, 0.02, cfgEnv.LSMBloomFPRate, 1e-9)
	require.True(t, cfgEnv.LSMSyncWAL)

	cfgFlag, err := Load(
		[]string{"--config", yamlPath, "--insecure-dev", "--storage-engine", "memory", "--lsm-compaction-trigger", "6"},
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, "memory", cfgFlag.StorageEngine)
	require.Equal(t, 6, cfgFlag.LSMCompactionTrigger)

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--node-id", "n1", "--insecure-dev", "--storage-engine", "rocks"}, "invalid storage_engine"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--storage-engine", "lsm", "--lsm-memtable-bytes", "0"}, "lsm_memtable_bytes must be > 0"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--storage-engine", "lsm", "--lsm-compaction-trigger", "0"}, "lsm_compaction_trigger must be > 0"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--storage-engine", "lsm", "--lsm-bloom-fp-rate", "1.0"}, "lsm_bloom_fp_rate must be in (0, 1)"},
	} {
		_, lerr := Load(tc.args, nil)
		require.Error(t, lerr)
		require.Contains(t, lerr.Error(), tc.want)
	}
}

func TestConfigSecuritySettings(t *testing.T) {
	t.Parallel()

	cfgDef, err := Load([]string{"--node-id", "n1", "--insecure-dev"}, nil)
	require.NoError(t, err)
	require.Equal(t, DefaultTLSReloadInterval, cfgDef.TLS.ReloadInterval)
	require.Equal(t, DefaultTLSExpiryWarnWindow, cfgDef.TLS.ExpiryWarnWindow)
	require.Equal(t, DefaultAuthTokenReloadInterval, cfgDef.Auth.TokenReloadInterval)
	require.False(t, cfgDef.Auth.ProtectAdminHTTP)
	require.Zero(t, cfgDef.Auth.RateLimitRPS)
	require.Zero(t, cfgDef.Auth.RateLimitBurst)
	require.Zero(t, cfgDef.Auth.MaxConcurrentRequests)

	yamlPath := filepath.Join(t.TempDir(), "sec.yaml")
	tokPath := filepath.Join(t.TempDir(), "tokens.yaml")
	require.NoError(t, os.WriteFile(tokPath, []byte("secret\n"), 0o600))
	require.NoError(t, os.WriteFile(yamlPath, []byte(`
node_id: n1
tls:
  enabled: false
  reload_interval: 15s
  expiry_warn_window: 168h
auth:
  token_file: `+tokPath+`
  token_reload_interval: 2s
  protect_admin_http: true
  rate_limit_rps: 50
  rate_limit_burst: 100
  max_concurrent_requests: 64
`), 0o600))

	cfgEnv, err := Load(
		[]string{"--config", yamlPath, "--insecure-dev"},
		func(k string) string {
			switch k {
			case "RAFTKV_AUTH_RATE_LIMIT_RPS":
				return "125.5"
			case "RAFTKV_MAX_CONCURRENT_REQUESTS":
				return "32"
			default:
				return ""
			}
		},
	)
	require.NoError(t, err)
	require.Equal(t, 15*time.Second, cfgEnv.TLS.ReloadInterval)
	require.Equal(t, 168*time.Hour, cfgEnv.TLS.ExpiryWarnWindow)
	require.Equal(t, 2*time.Second, cfgEnv.Auth.TokenReloadInterval)
	require.True(t, cfgEnv.Auth.ProtectAdminHTTP)
	require.InDelta(t, 125.5, cfgEnv.Auth.RateLimitRPS, 1e-9)
	require.Equal(t, 100, cfgEnv.Auth.RateLimitBurst)
	require.Equal(t, 32, cfgEnv.Auth.MaxConcurrentRequests)

	cfgFlag, err := Load(
		[]string{"--config", yamlPath, "--insecure-dev", "--rate-limit-burst", "20", "--tls-reload-interval", "0s"},
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, 20, cfgFlag.Auth.RateLimitBurst)
	require.Zero(t, cfgFlag.TLS.ReloadInterval)

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--node-id", "n1", "--insecure-dev", "--auth-protect-admin-http"}, "auth.protect_admin_http requires auth.token_file"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--rate-limit-rps", "-1"}, "rate_limit_rps"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--rate-limit-burst", "-1"}, "rate_limit_burst"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--max-concurrent-requests", "-1"}, "max_concurrent_requests"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--tls-reload-interval", "-1s"}, "tls.reload_interval"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--tls-expiry-warn-window", "-1s"}, "tls.expiry_warn_window"},
		{[]string{"--node-id", "n1", "--insecure-dev", "--auth-token-reload-interval", "-1s"}, "auth.token_reload_interval"},
	} {
		_, lerr := Load(tc.args, nil)
		require.Error(t, lerr)
		require.Contains(t, lerr.Error(), tc.want)
	}
}
