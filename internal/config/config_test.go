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
