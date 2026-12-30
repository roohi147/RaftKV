// Command raftkv-bench is a concurrent load generator and HDR-histogram
// latency/throughput benchmark tool for RaftKV supporting KV point ops,
// sequential/random access patterns, range/prefix scans, and multi-key transactions.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"

	"github.com/roohi147/raftkv/internal/security"
	"github.com/roohi147/raftkv/pkg/client"
)

type benchConfig struct {
	clients     int
	duration    time.Duration
	warmup      time.Duration
	readRatio   float64
	keySpace    int
	valueSize   int
	addrs       string
	label       string
	workload    string
	pattern     string
	scanLimit   int
	txnKeys     int
	noHeader    bool
	insecureDev bool
	tlsCA       string
	tlsCert     string
	tlsKey      string
	token       string
}

type benchResult struct {
	label   string
	ops     int64
	errors  int64
	retries uint64
	opsSec  float64
	p50Ms   float64
	p95Ms   float64
	p99Ms   float64
	p999Ms  float64
	elapsed time.Duration
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "raftkv-bench: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	cfg, err := parseFlags(args)
	if err != nil {
		return err
	}
	res, err := executeBench(context.Background(), cfg)
	if err != nil {
		return err
	}
	if !cfg.noHeader {
		if _, wErr := fmt.Fprintln(out, "| Scenario | Ops | Errors | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | p99.9 (ms) |"); wErr != nil {
			return wErr
		}
		if _, wErr := fmt.Fprintln(out, "|---|---:|---:|---:|---:|---:|---:|---:|"); wErr != nil {
			return wErr
		}
	}
	_, wErr := fmt.Fprintf(out, "| %s | %d | %d | %.1f | %.2f | %.2f | %.2f | %.2f |\n",
		res.label, res.ops, res.errors, res.opsSec, res.p50Ms, res.p95Ms, res.p99Ms, res.p999Ms)
	return wErr
}

func parseFlags(args []string) (benchConfig, error) {
	cfg := benchConfig{
		clients:   16,
		duration:  10 * time.Second,
		warmup:    2 * time.Second,
		readRatio: 0.5,
		keySpace:  1000,
		valueSize: 128,
		addrs:     "127.0.0.1:8001",
		label:     "benchmark",
		workload:  "kv",
		pattern:   "random",
		scanLimit: 50,
		txnKeys:   2,
	}

	fs := flag.NewFlagSet("raftkv-bench", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.IntVar(&cfg.clients, "clients", cfg.clients, "concurrent client workers")
	fs.DurationVar(&cfg.duration, "duration", cfg.duration, "measurement window")
	fs.DurationVar(&cfg.warmup, "warmup", cfg.warmup, "warmup window")
	fs.Float64Var(&cfg.readRatio, "read-ratio", cfg.readRatio, "fraction of Get reads [0.0..1.0]")
	fs.IntVar(&cfg.keySpace, "key-space", cfg.keySpace, "number of distinct keys")
	fs.IntVar(&cfg.valueSize, "value-size", cfg.valueSize, "value payload bytes for writes")
	fs.StringVar(&cfg.addrs, "addrs", cfg.addrs, "comma-separated cluster client gRPC addresses")
	fs.StringVar(&cfg.label, "label", cfg.label, "label column for markdown output")
	fs.StringVar(&cfg.workload, "workload", cfg.workload, "workload type (kv|read|write|mixed|scan|scan-prefix|txn)")
	fs.StringVar(&cfg.pattern, "pattern", cfg.pattern, "key access pattern (random|seq)")
	fs.IntVar(&cfg.scanLimit, "scan-limit", cfg.scanLimit, "limit per scan/scan-prefix operation")
	fs.IntVar(&cfg.txnKeys, "txn-keys", cfg.txnKeys, "number of keys updated per transaction")
	fs.BoolVar(&cfg.noHeader, "no-header", false, "omit markdown table header")
	fs.BoolVar(&cfg.insecureDev, "insecure-dev", false, "connect without TLS (dev only)")
	fs.StringVar(&cfg.tlsCA, "tls-ca", "", "TLS CA certificate path")
	fs.StringVar(&cfg.tlsCert, "tls-cert", "", "TLS client certificate path")
	fs.StringVar(&cfg.tlsKey, "tls-key", "", "TLS client key path")
	fs.StringVar(&cfg.token, "token", "", "bearer authentication token")

	if err := fs.Parse(args); err != nil {
		return benchConfig{}, err
	}
	if cfg.clients <= 0 {
		return benchConfig{}, errors.New("clients must be > 0")
	}
	if cfg.duration <= 0 {
		return benchConfig{}, errors.New("duration must be > 0")
	}
	if cfg.warmup < 0 {
		return benchConfig{}, errors.New("warmup must be >= 0")
	}
	if cfg.readRatio < 0 || cfg.readRatio > 1 {
		return benchConfig{}, errors.New("read-ratio must be in [0, 1]")
	}
	if cfg.keySpace <= 0 {
		return benchConfig{}, errors.New("key-space must be > 0")
	}
	if cfg.valueSize < 0 {
		return benchConfig{}, errors.New("value-size must be >= 0")
	}
	cfg.workload = strings.ToLower(strings.TrimSpace(cfg.workload))
	switch cfg.workload {
	case "kv", "mixed":
	case "read":
		cfg.readRatio = 1.0
	case "write":
		cfg.readRatio = 0.0
	case "scan", "scan-prefix", "txn":
	default:
		return benchConfig{}, fmt.Errorf("invalid workload %q (want kv|read|write|mixed|scan|scan-prefix|txn)", cfg.workload)
	}
	cfg.pattern = strings.ToLower(strings.TrimSpace(cfg.pattern))
	if cfg.pattern != "random" && cfg.pattern != "seq" {
		return benchConfig{}, fmt.Errorf("invalid pattern %q (want random|seq)", cfg.pattern)
	}
	if cfg.scanLimit <= 0 {
		return benchConfig{}, errors.New("scan-limit must be > 0")
	}
	if cfg.txnKeys <= 0 || cfg.txnKeys > 64 {
		return benchConfig{}, errors.New("txn-keys must be in [1, 64]")
	}
	if strings.TrimSpace(cfg.addrs) == "" {
		return benchConfig{}, errors.New("addrs must not be empty")
	}
	return cfg, nil
}

func executeBench(ctx context.Context, cfg benchConfig) (benchResult, error) {
	addrs := strings.Split(cfg.addrs, ",")
	for i := range addrs {
		addrs[i] = strings.TrimSpace(addrs[i])
	}

	cOpts := client.Options{
		Addrs:       addrs,
		BaseBackoff: 50 * time.Millisecond,
		MaxBackoff:  time.Second,
		MaxAttempts: 10,
		RPCTimeout:  5 * time.Second,
	}
	if !cfg.insecureDev {
		if cfg.tlsCA == "" {
			return benchResult{}, errors.New("TLS CA required via --tls-ca (or pass --insecure-dev)")
		}
		creds, err := security.NewClientCredentials(cfg.tlsCA, cfg.tlsCert, cfg.tlsKey, "")
		if err != nil {
			return benchResult{}, err
		}
		cOpts.DialCreds = creds
	}
	if cfg.token != "" {
		cOpts.PerRPCCreds = security.NewBearerTokenCredentials(cfg.token, !cfg.insecureDev)
	}

	// Pre-populate key space sequentially so read/scan/txn workloads hit populated keys.
	seedClient, err := client.New(cOpts)
	if err != nil {
		return benchResult{}, err
	}
	payload := bytes.Repeat([]byte("v"), max(1, cfg.valueSize))
	if cfg.valueSize == 0 {
		payload = nil
	}
	seedLimit := min(cfg.keySpace, 200)
	for i := range seedLimit {
		k := fmt.Sprintf("bench-k-%06d", i)
		if _, pErr := seedClient.Put(ctx, k, payload); pErr != nil {
			return benchResult{}, errors.Join(fmt.Errorf("seed key %s: %w", k, pErr), seedClient.Close())
		}
	}
	if cErr := seedClient.Close(); cErr != nil {
		return benchResult{}, cErr
	}

	workers := make([]*client.Client, cfg.clients)
	for i := range cfg.clients {
		cl, cErr := client.New(cOpts)
		if cErr != nil {
			closeErrs := []error{cErr}
			for j := range i {
				closeErrs = append(closeErrs, workers[j].Close())
			}
			return benchResult{}, errors.Join(closeErrs...)
		}
		workers[i] = cl
	}
	defer func() {
		for _, cl := range workers {
			if closeErr := cl.Close(); closeErr != nil {
				fmt.Fprintf(os.Stderr, "raftkv-bench: close client: %v\n", closeErr)
			}
		}
	}()

	var recording atomic.Bool
	var stopFlag atomic.Bool
	var errCount atomic.Int64
	var seqCounter atomic.Uint64
	hists := make([]*hdr.Histogram, cfg.clients)
	var wg sync.WaitGroup

	for i := range cfg.clients {
		hists[i] = hdr.New(1, 60_000_000, 3)
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(workerIdx+1), uint64(workerIdx+1)*0x9e3779b97f4a7c15)) //nolint:gosec // workload distribution, not crypto
			cl := workers[workerIdx]
			h := hists[workerIdx]
			for !stopFlag.Load() {
				idx := pickKeyIndex(cfg.pattern, cfg.keySpace, &seqCounter, rng)
				key := fmt.Sprintf("bench-k-%06d", idx)
				start := time.Now()
				opErr := runBenchOp(ctx, cl, cfg, key, idx, payload, rng)
				durUs := max(int64(1), time.Since(start).Microseconds())
				if recording.Load() {
					if opErr != nil {
						errCount.Add(1)
					} else if recErr := h.RecordValue(min(durUs, 60_000_000)); recErr != nil {
						errCount.Add(1)
					}
				}
			}
		}(i)
	}

	if cfg.warmup > 0 {
		time.Sleep(cfg.warmup)
	}
	recording.Store(true)
	measStart := time.Now()
	time.Sleep(cfg.duration)
	elapsed := time.Since(measStart)
	recording.Store(false)
	stopFlag.Store(true)
	wg.Wait()

	merged := hdr.New(1, 60_000_000, 3)
	for _, h := range hists {
		merged.Merge(h)
	}
	var retries uint64
	for _, cl := range workers {
		retries += cl.Stats().Retries
	}

	totalOps := merged.TotalCount()
	return benchResult{
		label:   cfg.label,
		ops:     totalOps,
		errors:  errCount.Load(),
		retries: retries,
		opsSec:  float64(totalOps) / elapsed.Seconds(),
		p50Ms:   float64(merged.ValueAtPercentile(50)) / 1000.0,
		p95Ms:   float64(merged.ValueAtPercentile(95)) / 1000.0,
		p99Ms:   float64(merged.ValueAtPercentile(99)) / 1000.0,
		p999Ms:  float64(merged.ValueAtPercentile(99.9)) / 1000.0,
		elapsed: elapsed,
	}, nil
}

func pickKeyIndex(pattern string, keySpace int, seqCounter *atomic.Uint64, rng *rand.Rand) int {
	if pattern == "seq" {
		n := seqCounter.Add(1) - 1
		return int(n % uint64(keySpace)) //nolint:gosec // bounded by keySpace
	}
	return rng.IntN(keySpace)
}

func runBenchOp(ctx context.Context, cl *client.Client, cfg benchConfig, key string, idx int, payload []byte, rng *rand.Rand) error {
	switch cfg.workload {
	case "scan":
		endIdx := min(cfg.keySpace, idx+cfg.scanLimit)
		endKey := fmt.Sprintf("bench-k-%06d", endIdx)
		_, err := cl.Scan(ctx, client.ScanOptions{
			StartKey: key,
			EndKey:   endKey,
			Limit:    uint32(cfg.scanLimit), //nolint:gosec // scanLimit validated > 0
		})
		return err
	case "scan-prefix":
		prefix := fmt.Sprintf("bench-k-%04d", idx/100)
		_, err := cl.ScanPrefix(ctx, prefix, client.ScanOptions{
			Limit: uint32(cfg.scanLimit), //nolint:gosec // scanLimit validated > 0
		})
		return err
	case "txn":
		tx := cl.BeginTxn()
		for j := range cfg.txnKeys {
			k := fmt.Sprintf("bench-k-%06d", (idx+j)%cfg.keySpace)
			tx.Put(k, payload)
		}
		res, err := tx.Commit(ctx)
		if err != nil {
			return err
		}
		if !res.Succeeded {
			return errors.New("txn aborted")
		}
		return nil
	default:
		if rng.Float64() < cfg.readRatio {
			_, _, err := cl.Get(ctx, key)
			return err
		}
		_, err := cl.Put(ctx, key, payload)
		return err
	}
}
