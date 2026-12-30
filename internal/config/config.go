package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	// DefaultRaftAddr is the default peer-to-peer gRPC listen address.
	DefaultRaftAddr = ":7001"
	// DefaultClientAddr is the default client gRPC listen address.
	DefaultClientAddr = ":8001"
	// DefaultAdminAddr is the default HTTP admin/metrics/health listen address.
	DefaultAdminAddr = ":9001"
	// DefaultHeartbeatInterval is the default Raft heartbeat period.
	DefaultHeartbeatInterval = 50 * time.Millisecond
	// DefaultElectionTimeoutMin is the minimum randomized election timeout.
	DefaultElectionTimeoutMin = 300 * time.Millisecond
	// DefaultElectionTimeoutMax is the maximum randomized election timeout.
	DefaultElectionTimeoutMax = 600 * time.Millisecond
	// DefaultSnapshotThreshold is the default applied-entry count before snapshotting.
	DefaultSnapshotThreshold uint64 = 10000
	// DefaultSnapshotRetain is the default number of snapshots kept on disk.
	DefaultSnapshotRetain = 2
	// DefaultWALSegmentSize is 64 MiB.
	DefaultWALSegmentSize int64 = 64 * 1024 * 1024
	// DefaultFsyncPolicy is the default WAL durability policy.
	DefaultFsyncPolicy = "always"
	// DefaultMaxAppendEntries is the maximum entries batched into one AppendEntries RPC.
	DefaultMaxAppendEntries = 512
	// DefaultMaxAppendBytes is the target byte ceiling (1 MiB) for one AppendEntries batch.
	DefaultMaxAppendBytes = 1024 * 1024
	// DefaultMaxInflightAppends is the per-follower pipelined AppendEntries limit.
	DefaultMaxInflightAppends = 64
	// DefaultRequestTimeout is the default client request deadline.
	DefaultRequestTimeout = 5 * time.Second
	// DefaultRaftRPCTimeout is the default timeout for heartbeats and vote RPCs.
	DefaultRaftRPCTimeout = 120 * time.Millisecond
	// DefaultRaftAppendTimeout is the default timeout for AppendEntries RPCs carrying entries.
	DefaultRaftAppendTimeout = 2 * time.Second
	// DefaultSnapshotProgressTimeout is the max idle gap between InstallSnapshot chunks.
	DefaultSnapshotProgressTimeout = 10 * time.Second
	// DefaultSnapshotInstallTimeout is the deadline for a follower to save a snapshot after the final chunk.
	DefaultSnapshotInstallTimeout = 60 * time.Second
	// DefaultMaxKeyBytes is the maximum allowed key size.
	DefaultMaxKeyBytes = 1024
	// DefaultMaxValueBytes is 1 MiB.
	DefaultMaxValueBytes = 1024 * 1024

	singleEntryOverheadBytes = 64 * 1024
	batchEntryOverheadBytes  = 128
	minGRPCMaxMessageBytes   = 4 * 1024 * 1024
	// DefaultLogLevel is the default structured log level.
	DefaultLogLevel = "info"
	// DefaultLogFormat is the default structured log format.
	DefaultLogFormat = "json"
	// DefaultStorageEngine selects the default KV state-machine backend ("memory" or "lsm").
	DefaultStorageEngine = "memory"
	// DefaultLSMMemtableBytes is the active memtable rotation threshold for LSMEngine (4 MiB).
	DefaultLSMMemtableBytes int64 = 4 * 1024 * 1024
	// DefaultLSMCompactionTrigger is the L0 SSTable count triggering background compaction.
	DefaultLSMCompactionTrigger = 4
	// DefaultLSMBloomFPRate is the Bloom filter target false-positive probability.
	DefaultLSMBloomFPRate = 0.01
	// DefaultLSMSyncWAL controls fsync durability on LSMEngine's internal WAL.
	DefaultLSMSyncWAL = true
	// DefaultTLSReloadInterval controls polling for live certificate/CA rotation (0 disables polling).
	DefaultTLSReloadInterval = 30 * time.Second
	// DefaultTLSExpiryWarnWindow sets how early near-expiry TLS certificates trigger warnings.
	DefaultTLSExpiryWarnWindow = 720 * time.Hour
	// DefaultAuthTokenReloadInterval controls polling for live bearer-token file reload (0 disables polling).
	DefaultAuthTokenReloadInterval = 5 * time.Second
)

// Peer describes a cluster member parsed from `id=host:port`.
type Peer struct {
	ID   string
	Addr string
}

// TLSConfig holds mTLS file paths, rotation intervals, and enablement state.
type TLSConfig struct {
	Enabled          bool          `yaml:"enabled"`
	CAFile           string        `yaml:"ca_file"`
	CertFile         string        `yaml:"cert_file"`
	KeyFile          string        `yaml:"key_file"`
	ReloadInterval   time.Duration `yaml:"reload_interval"`
	ExpiryWarnWindow time.Duration `yaml:"expiry_warn_window"`
}

// AuthConfig configures client/admin RBAC token authentication and rate/concurrency limits.
type AuthConfig struct {
	TokenFile             string        `yaml:"token_file"`
	TokenReloadInterval   time.Duration `yaml:"token_reload_interval"`
	ProtectAdminHTTP      bool          `yaml:"protect_admin_http"`
	RateLimitRPS          float64       `yaml:"rate_limit_rps"`
	RateLimitBurst        int           `yaml:"rate_limit_burst"`
	MaxConcurrentRequests int           `yaml:"max_concurrent_requests"`
}

// Config holds all runtime settings for a raftkv-server node.
type Config struct {
	ConfigFile              string        `yaml:"-"`
	NodeID                  string        `yaml:"node_id"`
	RaftAddr                string        `yaml:"raft_addr"`
	ClientAddr              string        `yaml:"client_addr"`
	AdminAddr               string        `yaml:"admin_addr"`
	Peers                   []string      `yaml:"peers"`
	ClientPeers             []string      `yaml:"client_peers"`
	DataDir                 string        `yaml:"data_dir"`
	Bootstrap               bool          `yaml:"bootstrap"`
	HeartbeatInterval       time.Duration `yaml:"heartbeat_interval"`
	ElectionTimeoutMin      time.Duration `yaml:"election_timeout_min"`
	ElectionTimeoutMax      time.Duration `yaml:"election_timeout_max"`
	SnapshotThreshold       uint64        `yaml:"snapshot_threshold"`
	SnapshotRetain          int           `yaml:"snapshot_retain"`
	WALSegmentSize          int64         `yaml:"wal_segment_size"`
	Fsync                   string        `yaml:"fsync"`
	MaxAppendEntries        int           `yaml:"max_append_entries"`
	MaxAppendBytes          int           `yaml:"max_append_bytes"`
	MaxInflightAppends      int           `yaml:"max_inflight_appends"`
	RaftRPCTimeout          time.Duration `yaml:"raft_rpc_timeout"`
	RaftAppendTimeout       time.Duration `yaml:"raft_append_timeout"`
	SnapshotProgressTimeout time.Duration `yaml:"snapshot_progress_timeout"`
	SnapshotInstallTimeout  time.Duration `yaml:"snapshot_install_timeout"`
	RequestTimeout          time.Duration `yaml:"request_timeout"`
	MaxKeyBytes             int           `yaml:"max_key_bytes"`
	MaxValueBytes           int           `yaml:"max_value_bytes"`
	InsecureDev             bool          `yaml:"-"`
	TLS                     TLSConfig     `yaml:"tls"`
	Auth                    AuthConfig    `yaml:"auth"`
	LogLevel                string        `yaml:"log_level"`
	LogFormat               string        `yaml:"log_format"`
	StorageEngine           string        `yaml:"storage_engine"`
	LSMMemtableBytes        int64         `yaml:"lsm_memtable_bytes"`
	LSMCompactionTrigger    int           `yaml:"lsm_compaction_trigger"`
	LSMBloomFPRate          float64       `yaml:"lsm_bloom_fp_rate"`
	LSMSyncWAL              bool          `yaml:"lsm_sync_wal"`
	RestoreFile             string        `yaml:"-"`

	ParsedPeers       []Peer `yaml:"-"`
	ParsedClientPeers []Peer `yaml:"-"`
}

// Default returns a Config populated with spec defaults (§5.1).
func Default() Config {
	return Config{
		RaftAddr:                DefaultRaftAddr,
		ClientAddr:              DefaultClientAddr,
		AdminAddr:               DefaultAdminAddr,
		HeartbeatInterval:       DefaultHeartbeatInterval,
		ElectionTimeoutMin:      DefaultElectionTimeoutMin,
		ElectionTimeoutMax:      DefaultElectionTimeoutMax,
		SnapshotThreshold:       DefaultSnapshotThreshold,
		SnapshotRetain:          DefaultSnapshotRetain,
		WALSegmentSize:          DefaultWALSegmentSize,
		Fsync:                   DefaultFsyncPolicy,
		MaxAppendEntries:        DefaultMaxAppendEntries,
		MaxAppendBytes:          DefaultMaxAppendBytes,
		MaxInflightAppends:      DefaultMaxInflightAppends,
		RaftRPCTimeout:          DefaultRaftRPCTimeout,
		RaftAppendTimeout:       DefaultRaftAppendTimeout,
		SnapshotProgressTimeout: DefaultSnapshotProgressTimeout,
		SnapshotInstallTimeout:  DefaultSnapshotInstallTimeout,
		RequestTimeout:          DefaultRequestTimeout,
		MaxKeyBytes:             DefaultMaxKeyBytes,
		MaxValueBytes:           DefaultMaxValueBytes,
		TLS: TLSConfig{
			Enabled:          true,
			ReloadInterval:   DefaultTLSReloadInterval,
			ExpiryWarnWindow: DefaultTLSExpiryWarnWindow,
		},
		Auth: AuthConfig{
			TokenReloadInterval: DefaultAuthTokenReloadInterval,
		},
		LogLevel:             DefaultLogLevel,
		LogFormat:            DefaultLogFormat,
		StorageEngine:        DefaultStorageEngine,
		LSMMemtableBytes:     DefaultLSMMemtableBytes,
		LSMCompactionTrigger: DefaultLSMCompactionTrigger,
		LSMBloomFPRate:       DefaultLSMBloomFPRate,
		LSMSyncWAL:           DefaultLSMSyncWAL,
	}
}

// Load loads configuration using strict precedence:
// CLI flags > environment variables (RAFTKV_*) > YAML config file > defaults.
func Load(args []string, getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}

	cfg := Default()

	// Pre-scan args/env to locate --config / RAFTKV_CONFIG before loading YAML.
	configPath := strings.TrimSpace(getenv("RAFTKV_CONFIG"))
	if p, ok := extractConfigFlag(args); ok {
		configPath = p
	}
	if configPath != "" {
		if err := loadYAML(configPath, &cfg); err != nil {
			return Config{}, err
		}
		cfg.ConfigFile = configPath
	}

	if err := applyEnv(&cfg, getenv); err != nil {
		return Config{}, err
	}

	if err := applyFlags(&cfg, args); err != nil {
		return Config{}, err
	}

	if cfg.InsecureDev {
		cfg.TLS.Enabled = false
	}

	if cfg.DataDir == "" && cfg.NodeID != "" {
		cfg.DataDir = filepath.Join(".", "data", cfg.NodeID)
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks all configuration invariants and parses peer specs.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.NodeID) == "" {
		return errors.New("config: node_id is required")
	}
	if err := validateAddr("raft_addr", c.RaftAddr); err != nil {
		return err
	}
	if err := validateAddr("client_addr", c.ClientAddr); err != nil {
		return err
	}
	if err := validateAddr("admin_addr", c.AdminAddr); err != nil {
		return err
	}
	if strings.TrimSpace(c.DataDir) == "" {
		return errors.New("config: data_dir is required")
	}
	if c.HeartbeatInterval <= 0 {
		return errors.New("config: heartbeat_interval must be > 0")
	}
	if c.ElectionTimeoutMin < 5*c.HeartbeatInterval {
		return fmt.Errorf("config: election_timeout_min (%s) must be >= 5x heartbeat_interval (%s)",
			c.ElectionTimeoutMin, 5*c.HeartbeatInterval)
	}
	if c.ElectionTimeoutMax < c.ElectionTimeoutMin {
		return fmt.Errorf("config: election_timeout_max (%s) must be >= election_timeout_min (%s)",
			c.ElectionTimeoutMax, c.ElectionTimeoutMin)
	}
	if c.SnapshotThreshold == 0 {
		return errors.New("config: snapshot_threshold must be > 0")
	}
	if c.SnapshotRetain <= 0 {
		return errors.New("config: snapshot_retain must be > 0")
	}
	if c.WALSegmentSize <= 0 {
		return errors.New("config: wal_segment_size must be > 0")
	}
	switch c.Fsync {
	case "always", "batch":
	default:
		return fmt.Errorf("config: fsync must be 'always' or 'batch', got %q", c.Fsync)
	}
	if c.MaxAppendEntries <= 0 {
		return errors.New("config: max_append_entries must be > 0")
	}
	if c.MaxAppendBytes <= 0 {
		return errors.New("config: max_append_bytes must be > 0")
	}
	if c.MaxInflightAppends <= 0 {
		return errors.New("config: max_inflight_appends must be > 0")
	}
	if c.RaftRPCTimeout <= 0 {
		return errors.New("config: raft_rpc_timeout must be > 0")
	}
	if c.RaftAppendTimeout <= 0 {
		return errors.New("config: raft_append_timeout must be > 0")
	}
	if c.SnapshotProgressTimeout <= 0 {
		return errors.New("config: snapshot_progress_timeout must be > 0")
	}
	if c.SnapshotInstallTimeout <= 0 {
		return errors.New("config: snapshot_install_timeout must be > 0")
	}
	if c.RequestTimeout <= 0 {
		return errors.New("config: request_timeout must be > 0")
	}
	if c.MaxKeyBytes <= 0 {
		return errors.New("config: max_key_bytes must be > 0")
	}
	if c.MaxValueBytes <= 0 {
		return errors.New("config: max_value_bytes must be > 0")
	}
	// Derive gRPC bounds and verify that the largest legal CAS (ExpectedValue + NewValue + Key)
	// and bounded AppendEntries batch fit without overflowing 32-bit gRPC frame sizes.
	singleBound := int64(2)*int64(c.MaxValueBytes) + int64(c.MaxKeyBytes) + singleEntryOverheadBytes
	batchBound := int64(c.MaxAppendBytes) + int64(c.MaxAppendEntries)*batchEntryOverheadBytes + singleEntryOverheadBytes
	if singleBound > math.MaxInt32 || batchBound > math.MaxInt32 {
		return errors.New("config: max_value_bytes/max_append_bytes exceed maximum gRPC frame size")
	}

	if !c.TLS.Enabled && !c.InsecureDev {
		return errors.New("config: tls.enabled=false requires explicit --insecure-dev flag")
	}
	if c.TLS.Enabled {
		if c.TLS.CAFile == "" || c.TLS.CertFile == "" || c.TLS.KeyFile == "" {
			return errors.New("config: tls.ca_file, tls.cert_file, and tls.key_file are required when tls.enabled is true")
		}
	}
	if c.TLS.ReloadInterval < 0 {
		return errors.New("config: tls.reload_interval must be >= 0")
	}
	if c.TLS.ExpiryWarnWindow < 0 {
		return errors.New("config: tls.expiry_warn_window must be >= 0")
	}
	if c.Auth.TokenReloadInterval < 0 {
		return errors.New("config: auth.token_reload_interval must be >= 0")
	}
	if c.Auth.ProtectAdminHTTP && strings.TrimSpace(c.Auth.TokenFile) == "" {
		return errors.New("config: auth.protect_admin_http requires auth.token_file")
	}
	if c.Auth.RateLimitRPS < 0 {
		return errors.New("config: auth.rate_limit_rps must be >= 0")
	}
	if c.Auth.RateLimitBurst < 0 {
		return errors.New("config: auth.rate_limit_burst must be >= 0")
	}
	if c.Auth.MaxConcurrentRequests < 0 {
		return errors.New("config: auth.max_concurrent_requests must be >= 0")
	}

	switch strings.ToLower(c.LogLevel) {
	case "debug", "info", "warn", "error":
		c.LogLevel = strings.ToLower(c.LogLevel)
	default:
		return fmt.Errorf("config: invalid log_level %q (want debug|info|warn|error)", c.LogLevel)
	}

	switch strings.ToLower(c.LogFormat) {
	case "json", "text":
		c.LogFormat = strings.ToLower(c.LogFormat)
	default:
		return fmt.Errorf("config: invalid log_format %q (want json|text)", c.LogFormat)
	}

	if strings.TrimSpace(c.StorageEngine) == "" {
		c.StorageEngine = DefaultStorageEngine
	}
	switch strings.ToLower(c.StorageEngine) {
	case "memory", "lsm":
		c.StorageEngine = strings.ToLower(c.StorageEngine)
	default:
		return fmt.Errorf("config: invalid storage_engine %q (want memory|lsm)", c.StorageEngine)
	}
	if c.StorageEngine == "lsm" {
		if c.LSMMemtableBytes <= 0 {
			return errors.New("config: lsm_memtable_bytes must be > 0")
		}
		if c.LSMCompactionTrigger <= 0 {
			return errors.New("config: lsm_compaction_trigger must be > 0")
		}
		if c.LSMBloomFPRate <= 0 || c.LSMBloomFPRate >= 1 {
			return errors.New("config: lsm_bloom_fp_rate must be in (0, 1)")
		}
	} else {
		if c.LSMMemtableBytes < 0 {
			return errors.New("config: lsm_memtable_bytes must be >= 0")
		}
		if c.LSMCompactionTrigger < 0 {
			return errors.New("config: lsm_compaction_trigger must be >= 0")
		}
		if c.LSMBloomFPRate < 0 || c.LSMBloomFPRate >= 1 {
			return errors.New("config: lsm_bloom_fp_rate must be in [0, 1)")
		}
	}

	peers, err := parsePeers(c.Peers)
	if err != nil {
		return err
	}
	if c.Bootstrap && len(peers) == 0 {
		return errors.New("config: peers are required when bootstrap=true")
	}
	c.ParsedPeers = peers
	clientPeers, err := parsePeers(c.ClientPeers)
	if err != nil {
		return fmt.Errorf("config: client_peers: %w", err)
	}
	c.ParsedClientPeers = clientPeers
	return nil
}

// ClientGRPCMaxMessageBytes returns the send/receive gRPC limit needed to accept
// the largest legal client Put or CompareAndSwap request (ExpectedValue + NewValue + Key + overhead).
func (c *Config) ClientGRPCMaxMessageBytes() int {
	singleWrite := 2*c.MaxValueBytes + c.MaxKeyBytes + singleEntryOverheadBytes
	return max(minGRPCMaxMessageBytes, singleWrite)
}

// PeerGRPCMaxMessageBytes returns the Raft peer gRPC send/receive limit needed to
// transmit both max_append_bytes batches and a single oversized CAS entry.
func (c *Config) PeerGRPCMaxMessageBytes() int {
	batchBound := c.MaxAppendBytes + c.MaxAppendEntries*batchEntryOverheadBytes + singleEntryOverheadBytes
	return max(c.ClientGRPCMaxMessageBytes(), batchBound)
}

func validateAddr(field, addr string) error {
	if strings.TrimSpace(addr) == "" {
		return fmt.Errorf("config: %s is required", field)
	}
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return fmt.Errorf("config: invalid %s %q: %w", field, addr, err)
	}
	return nil
}

func parsePeers(raw []string) ([]Peer, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]Peer, 0, len(raw))
	for _, entry := range raw {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		id, addr, ok := strings.Cut(entry, "=")
		id = strings.TrimSpace(id)
		addr = strings.TrimSpace(addr)
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("config: invalid peer %q (expected id=host:port)", entry)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("config: invalid peer address for %q (%q): %w", id, addr, err)
		}
		if _, dup := seen[id]; dup {
			return nil, fmt.Errorf("config: duplicate peer id %q", id)
		}
		seen[id] = struct{}{}
		out = append(out, Peer{ID: id, Addr: addr})
	}
	return out, nil
}

func loadYAML(path string, cfg *Config) error {
	data, err := os.ReadFile(filepath.Clean(path)) //nolint:gosec // user-specified config file path
	if err != nil {
		return fmt.Errorf("config: read yaml %s: %w", path, err)
	}
	dec := yaml.NewDecoder(strings.NewReader(string(data)))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("config: parse yaml %s: %w", path, err)
	}
	return nil
}

func applyEnv(cfg *Config, getenv func(string) string) error {
	if err := applyEnvStrings(cfg, getenv); err != nil {
		return err
	}
	if err := applyEnvDurations(cfg, getenv); err != nil {
		return err
	}
	return applyEnvNumbersAndBools(cfg, getenv)
}

func applyEnvStrings(cfg *Config, getenv func(string) string) error {
	strVars := []struct {
		key string
		dst *string
	}{
		{"RAFTKV_NODE_ID", &cfg.NodeID},
		{"RAFTKV_RAFT_ADDR", &cfg.RaftAddr},
		{"RAFTKV_CLIENT_ADDR", &cfg.ClientAddr},
		{"RAFTKV_ADMIN_ADDR", &cfg.AdminAddr},
		{"RAFTKV_DATA_DIR", &cfg.DataDir},
		{"RAFTKV_FSYNC", &cfg.Fsync},
		{"RAFTKV_TLS_CA_FILE", &cfg.TLS.CAFile},
		{"RAFTKV_TLS_CERT_FILE", &cfg.TLS.CertFile},
		{"RAFTKV_TLS_KEY_FILE", &cfg.TLS.KeyFile},
		{"RAFTKV_AUTH_TOKEN_FILE", &cfg.Auth.TokenFile},
		{"RAFTKV_LOG_LEVEL", &cfg.LogLevel},
		{"RAFTKV_LOG_FORMAT", &cfg.LogFormat},
		{"RAFTKV_STORAGE_ENGINE", &cfg.StorageEngine},
		{"RAFTKV_RESTORE_FILE", &cfg.RestoreFile},
	}
	for _, sv := range strVars {
		if v := getenv(sv.key); v != "" {
			*sv.dst = v
		}
	}
	if v := getenv("RAFTKV_PEERS"); v != "" {
		cfg.Peers = splitCommaList(v)
	}
	if v := getenv("RAFTKV_CLIENT_PEERS"); v != "" {
		cfg.ClientPeers = splitCommaList(v)
	}
	return nil
}

func applyEnvDurations(cfg *Config, getenv func(string) string) error {
	durVars := []struct {
		key string
		dst *time.Duration
	}{
		{"RAFTKV_HEARTBEAT_INTERVAL", &cfg.HeartbeatInterval},
		{"RAFTKV_ELECTION_TIMEOUT_MIN", &cfg.ElectionTimeoutMin},
		{"RAFTKV_ELECTION_TIMEOUT_MAX", &cfg.ElectionTimeoutMax},
		{"RAFTKV_RAFT_RPC_TIMEOUT", &cfg.RaftRPCTimeout},
		{"RAFTKV_RAFT_APPEND_TIMEOUT", &cfg.RaftAppendTimeout},
		{"RAFTKV_SNAPSHOT_PROGRESS_TIMEOUT", &cfg.SnapshotProgressTimeout},
		{"RAFTKV_SNAPSHOT_INSTALL_TIMEOUT", &cfg.SnapshotInstallTimeout},
		{"RAFTKV_REQUEST_TIMEOUT", &cfg.RequestTimeout},
		{"RAFTKV_TLS_RELOAD_INTERVAL", &cfg.TLS.ReloadInterval},
		{"RAFTKV_TLS_EXPIRY_WARN_WINDOW", &cfg.TLS.ExpiryWarnWindow},
		{"RAFTKV_AUTH_TOKEN_RELOAD_INTERVAL", &cfg.Auth.TokenReloadInterval},
	}
	for _, dv := range durVars {
		if v := getenv(dv.key); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil {
				return fmt.Errorf("config: invalid %s=%q: %w", dv.key, v, err)
			}
			*dv.dst = d
		}
	}
	return nil
}

func applyEnvNumbersAndBools(cfg *Config, getenv func(string) string) error {
	if v := getenv("RAFTKV_BOOTSTRAP"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("config: invalid RAFTKV_BOOTSTRAP=%q: %w", v, err)
		}
		cfg.Bootstrap = b
	}
	if v := getenv("RAFTKV_TLS_ENABLED"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("config: invalid RAFTKV_TLS_ENABLED=%q: %w", v, err)
		}
		cfg.TLS.Enabled = b
	}
	if v := getenv("RAFTKV_INSECURE_DEV"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("config: invalid RAFTKV_INSECURE_DEV=%q: %w", v, err)
		}
		cfg.InsecureDev = b
	}
	if v := getenv("RAFTKV_SNAPSHOT_THRESHOLD"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return fmt.Errorf("config: invalid RAFTKV_SNAPSHOT_THRESHOLD=%q: %w", v, err)
		}
		cfg.SnapshotThreshold = n
	}
	intVars := []struct {
		key string
		dst *int
	}{
		{"RAFTKV_SNAPSHOT_RETAIN", &cfg.SnapshotRetain},
		{"RAFTKV_MAX_APPEND_ENTRIES", &cfg.MaxAppendEntries},
		{"RAFTKV_MAX_APPEND_BYTES", &cfg.MaxAppendBytes},
		{"RAFTKV_MAX_INFLIGHT_APPENDS", &cfg.MaxInflightAppends},
		{"RAFTKV_MAX_KEY_BYTES", &cfg.MaxKeyBytes},
		{"RAFTKV_MAX_VALUE_BYTES", &cfg.MaxValueBytes},
		{"RAFTKV_LSM_COMPACTION_TRIGGER", &cfg.LSMCompactionTrigger},
		{"RAFTKV_AUTH_RATE_LIMIT_BURST", &cfg.Auth.RateLimitBurst},
		{"RAFTKV_MAX_CONCURRENT_REQUESTS", &cfg.Auth.MaxConcurrentRequests},
	}
	for _, iv := range intVars {
		if v := getenv(iv.key); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				return fmt.Errorf("config: invalid %s=%q: %w", iv.key, v, err)
			}
			*iv.dst = n
		}
	}
	if v := getenv("RAFTKV_AUTH_PROTECT_ADMIN_HTTP"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("config: invalid RAFTKV_AUTH_PROTECT_ADMIN_HTTP=%q: %w", v, err)
		}
		cfg.Auth.ProtectAdminHTTP = b
	}
	if v := getenv("RAFTKV_AUTH_RATE_LIMIT_RPS"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("config: invalid RAFTKV_AUTH_RATE_LIMIT_RPS=%q: %w", v, err)
		}
		cfg.Auth.RateLimitRPS = f
	}
	if v := getenv("RAFTKV_LSM_MEMTABLE_BYTES"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("config: invalid RAFTKV_LSM_MEMTABLE_BYTES=%q: %w", v, err)
		}
		cfg.LSMMemtableBytes = n
	}
	if v := getenv("RAFTKV_LSM_BLOOM_FP_RATE"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("config: invalid RAFTKV_LSM_BLOOM_FP_RATE=%q: %w", v, err)
		}
		cfg.LSMBloomFPRate = f
	}
	if v := getenv("RAFTKV_LSM_SYNC_WAL"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("config: invalid RAFTKV_LSM_SYNC_WAL=%q: %w", v, err)
		}
		cfg.LSMSyncWAL = b
	}
	if v := getenv("RAFTKV_WAL_SEGMENT_SIZE"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("config: invalid RAFTKV_WAL_SEGMENT_SIZE=%q: %w", v, err)
		}
		cfg.WALSegmentSize = n
	}
	return nil
}

func applyFlags(cfg *Config, args []string) error {
	fs := flag.NewFlagSet("raftkv-server", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var configFile string
	var peersCSV string
	var clientPeersCSV string
	fs.StringVar(&configFile, "config", cfg.ConfigFile, "path to YAML config file")
	fs.StringVar(&cfg.NodeID, "node-id", cfg.NodeID, "unique node identifier")
	fs.StringVar(&cfg.RaftAddr, "raft-addr", cfg.RaftAddr, "peer gRPC address")
	fs.StringVar(&cfg.ClientAddr, "client-addr", cfg.ClientAddr, "client gRPC address")
	fs.StringVar(&cfg.AdminAddr, "admin-addr", cfg.AdminAddr, "admin HTTP address")
	fs.StringVar(&peersCSV, "peers", "", "comma-separated id=host:port peer Raft addresses")
	fs.StringVar(&clientPeersCSV, "client-peers", "", "comma-separated id=host:port peer client addresses for LeaderHint")
	fs.StringVar(&cfg.DataDir, "data-dir", cfg.DataDir, "data directory")
	fs.BoolVar(&cfg.Bootstrap, "bootstrap", cfg.Bootstrap, "bootstrap initial cluster")
	fs.DurationVar(&cfg.HeartbeatInterval, "heartbeat-interval", cfg.HeartbeatInterval, "heartbeat interval")
	fs.DurationVar(&cfg.ElectionTimeoutMin, "election-timeout-min", cfg.ElectionTimeoutMin, "min election timeout")
	fs.DurationVar(&cfg.ElectionTimeoutMax, "election-timeout-max", cfg.ElectionTimeoutMax, "max election timeout")
	fs.Uint64Var(&cfg.SnapshotThreshold, "snapshot-threshold", cfg.SnapshotThreshold, "entries before snapshot")
	fs.IntVar(&cfg.SnapshotRetain, "snapshot-retain", cfg.SnapshotRetain, "snapshots retained")
	fs.Int64Var(&cfg.WALSegmentSize, "wal-segment-size", cfg.WALSegmentSize, "WAL segment size in bytes")
	fs.StringVar(&cfg.Fsync, "fsync", cfg.Fsync, "WAL fsync policy (always|batch)")
	fs.IntVar(&cfg.MaxAppendEntries, "max-append-entries", cfg.MaxAppendEntries, "max entries per AppendEntries")
	fs.IntVar(&cfg.MaxAppendBytes, "max-append-bytes", cfg.MaxAppendBytes, "max payload bytes per AppendEntries")
	fs.IntVar(&cfg.MaxInflightAppends, "max-inflight-appends", cfg.MaxInflightAppends, "max inflight AppendEntries")
	fs.DurationVar(&cfg.RaftRPCTimeout, "raft-rpc-timeout", cfg.RaftRPCTimeout, "Raft heartbeat and vote RPC timeout")
	fs.DurationVar(&cfg.RaftAppendTimeout, "raft-append-timeout", cfg.RaftAppendTimeout, "Raft AppendEntries RPC timeout when carrying entries")
	fs.DurationVar(&cfg.SnapshotProgressTimeout, "snapshot-progress-timeout", cfg.SnapshotProgressTimeout, "max time between InstallSnapshot chunk writes before cancelling")
	fs.DurationVar(&cfg.SnapshotInstallTimeout, "snapshot-install-timeout", cfg.SnapshotInstallTimeout, "max time waiting for follower to save snapshot after final chunk")
	fs.DurationVar(&cfg.RequestTimeout, "request-timeout", cfg.RequestTimeout, "client request timeout")
	fs.IntVar(&cfg.MaxKeyBytes, "max-key-bytes", cfg.MaxKeyBytes, "max key bytes")
	fs.IntVar(&cfg.MaxValueBytes, "max-value-bytes", cfg.MaxValueBytes, "max value bytes")
	fs.BoolVar(&cfg.InsecureDev, "insecure-dev", cfg.InsecureDev, "disable TLS for local development")
	fs.BoolVar(&cfg.TLS.Enabled, "tls-enabled", cfg.TLS.Enabled, "enable TLS")
	fs.StringVar(&cfg.TLS.CAFile, "tls-ca-file", cfg.TLS.CAFile, "TLS CA file")
	fs.StringVar(&cfg.TLS.CertFile, "tls-cert-file", cfg.TLS.CertFile, "TLS cert file")
	fs.StringVar(&cfg.TLS.KeyFile, "tls-key-file", cfg.TLS.KeyFile, "TLS key file")
	fs.DurationVar(&cfg.TLS.ReloadInterval, "tls-reload-interval", cfg.TLS.ReloadInterval, "TLS certificate reload polling interval (0 disables)")
	fs.DurationVar(&cfg.TLS.ExpiryWarnWindow, "tls-expiry-warn-window", cfg.TLS.ExpiryWarnWindow, "warn when TLS cert expires within this duration")
	fs.StringVar(&cfg.Auth.TokenFile, "auth-token-file", cfg.Auth.TokenFile, "bearer token file")
	fs.DurationVar(&cfg.Auth.TokenReloadInterval, "auth-token-reload-interval", cfg.Auth.TokenReloadInterval, "bearer token file reload interval (0 disables)")
	fs.BoolVar(&cfg.Auth.ProtectAdminHTTP, "auth-protect-admin-http", cfg.Auth.ProtectAdminHTTP, "require bearer auth on HTTP /metrics, /debug/pprof, and reload endpoints")
	fs.Float64Var(&cfg.Auth.RateLimitRPS, "rate-limit-rps", cfg.Auth.RateLimitRPS, "per-client rate limit in requests/sec (0 disables)")
	fs.IntVar(&cfg.Auth.RateLimitBurst, "rate-limit-burst", cfg.Auth.RateLimitBurst, "per-client token-bucket burst capacity")
	fs.IntVar(&cfg.Auth.MaxConcurrentRequests, "max-concurrent-requests", cfg.Auth.MaxConcurrentRequests, "max concurrent active client/admin RPCs (0 disables)")
	fs.StringVar(&cfg.LogLevel, "log-level", cfg.LogLevel, "log level")
	fs.StringVar(&cfg.LogFormat, "log-format", cfg.LogFormat, "log format")
	fs.StringVar(&cfg.StorageEngine, "storage-engine", cfg.StorageEngine, "KV storage engine backend (memory|lsm)")
	fs.Int64Var(&cfg.LSMMemtableBytes, "lsm-memtable-bytes", cfg.LSMMemtableBytes, "LSM active memtable rotation size in bytes")
	fs.IntVar(&cfg.LSMCompactionTrigger, "lsm-compaction-trigger", cfg.LSMCompactionTrigger, "LSM L0 table count triggering compaction")
	fs.Float64Var(&cfg.LSMBloomFPRate, "lsm-bloom-fp-rate", cfg.LSMBloomFPRate, "LSM Bloom filter false-positive probability")
	fs.BoolVar(&cfg.LSMSyncWAL, "lsm-sync-wal", cfg.LSMSyncWAL, "fsync LSM storage WAL on every batch")
	fs.StringVar(&cfg.RestoreFile, "restore", cfg.RestoreFile, "path to snapshot backup file to restore single-node cluster from")

	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("config: parse flags: %w", err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("config: unexpected positional arguments: %v", fs.Args())
	}
	if peersCSV != "" {
		cfg.Peers = splitCommaList(peersCSV)
	}
	if clientPeersCSV != "" {
		cfg.ClientPeers = splitCommaList(clientPeersCSV)
	}
	return nil
}

func extractConfigFlag(args []string) (string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if v, ok := strings.CutPrefix(arg, "--config="); ok {
			return v, true
		}
		if v, ok := strings.CutPrefix(arg, "-config="); ok {
			return v, true
		}
		if (arg == "--config" || arg == "-config") && i+1 < len(args) {
			return args[i+1], true
		}
	}
	return "", false
}

func splitCommaList(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
