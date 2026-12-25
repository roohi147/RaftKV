package linearizability

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/server"
	"github.com/roohi147/raftkv/pkg/client"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func testSeed(t *testing.T) int64 {
	t.Helper()
	if raw := os.Getenv("RAFTKV_SEED"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		require.NoError(t, err)
		t.Logf("using RAFTKV_SEED=%d", v)
		return v
	}
	v := time.Now().UnixNano()
	t.Logf("generated RAFTKV_SEED=%d", v)
	return v
}

func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	return addr
}

func TestLinearizabilityModelRejectsStaleRead(t *testing.T) {
	t.Parallel()
	model := KVModel()

	valid := []porcupine.Operation{
		{ClientId: 0, Input: KVInput{Op: OpPut, Key: "x", Value: "1"}, Call: 0, Output: KVOutput{}, Return: 10},
		{ClientId: 1, Input: KVInput{Op: OpCAS, Key: "x", Expected: "1", ExpectPresent: true, Value: "2"}, Call: 15, Output: KVOutput{Swapped: true, Found: true, Value: "2"}, Return: 25},
		{ClientId: 2, Input: KVInput{Op: OpGet, Key: "x"}, Call: 30, Output: KVOutput{Found: true, Value: "2"}, Return: 40},
	}
	res, _ := porcupine.CheckOperationsVerbose(model, valid, 5*time.Second)
	require.Equal(t, porcupine.Ok, res)

	// Inject a stale read returning "1" strictly after CAS updated "x" -> "2".
	stale := append([]porcupine.Operation(nil), valid...)
	stale = append(stale, porcupine.Operation{
		ClientId: 3,
		Input:    KVInput{Op: OpGet, Key: "x"},
		Call:     45,
		Output:   KVOutput{Found: true, Value: "1"},
		Return:   55,
	})
	badRes, info := porcupine.CheckOperationsVerbose(model, stale, 5*time.Second)
	require.Equal(t, porcupine.Illegal, badRes)

	htmlPath := filepath.Join(t.TempDir(), "porcupine-stale.html")
	require.NoError(t, porcupine.VisualizePath(model, info, htmlPath))
	stat, err := os.Stat(htmlPath)
	require.NoError(t, err)
	require.Greater(t, stat.Size(), int64(0))
}

func TestLinearizabilityChaos20Runs(t *testing.T) {
	baseSeed := testSeed(t)
	runs := 20
	if testing.Short() {
		runs = 5
	}

	for runIdx := range runs {
		runSeed := baseSeed + int64(runIdx)
		t.Run(fmt.Sprintf("run-%02d", runIdx), func(t *testing.T) {
			verifyChaosLinearizabilityRun(t, runIdx, runSeed)
		})
	}
}

func verifyChaosLinearizabilityRun(t *testing.T, runIdx int, seed int64) {
	t.Helper()

	ids := []string{"n1", "n2", "n3"}
	raftAddrs := make(map[string]string, 3)
	clientAddrs := make(map[string]string, 3)
	adminAddrs := make(map[string]string, 3)
	peers := make([]string, 3)
	for i, id := range ids {
		raftAddrs[id] = freeAddr(t)
		clientAddrs[id] = freeAddr(t)
		adminAddrs[id] = freeAddr(t)
		peers[i] = fmt.Sprintf("%s=%s", id, raftAddrs[id])
	}

	rootDir := t.TempDir()
	var rtMu sync.Mutex
	runtimes := make(map[string]*server.NodeRuntime, 3)

	startNode := func(id string) {
		cfg := config.Config{
			NodeID:                  id,
			RaftAddr:                raftAddrs[id],
			ClientAddr:              clientAddrs[id],
			AdminAddr:               adminAddrs[id],
			Peers:                   peers,
			DataDir:                 filepath.Join(rootDir, id),
			Bootstrap:               true,
			HeartbeatInterval:       30 * time.Millisecond,
			ElectionTimeoutMin:      180 * time.Millisecond,
			ElectionTimeoutMax:      360 * time.Millisecond,
			SnapshotThreshold:       25,
			SnapshotRetain:          2,
			WALSegmentSize:          512 * 1024,
			Fsync:                   "batch",
			MaxAppendEntries:        64,
			MaxAppendBytes:          config.DefaultMaxAppendBytes,
			MaxInflightAppends:      8,
			RaftRPCTimeout:          config.DefaultRaftRPCTimeout,
			RaftAppendTimeout:       config.DefaultRaftAppendTimeout,
			SnapshotProgressTimeout: config.DefaultSnapshotProgressTimeout,
			SnapshotInstallTimeout:  config.DefaultSnapshotInstallTimeout,
			RequestTimeout:          2 * time.Second,
			MaxKeyBytes:             1024,
			MaxValueBytes:           1024 * 1024,
			InsecureDev:             true,
			TLS:                     config.TLSConfig{Enabled: false},
			LogLevel:                "error",
			LogFormat:               "json",
		}
		require.NoError(t, cfg.Validate())

		rt, err := server.NewNodeRuntime(server.RuntimeOptions{
			Config:      cfg,
			ClientAddrs: clientAddrs,
		})
		require.NoError(t, err)
		require.NoError(t, rt.Start())
		rtMu.Lock()
		runtimes[id] = rt
		rtMu.Unlock()
	}

	stopNode := func(id string) {
		rtMu.Lock()
		rt := runtimes[id]
		runtimes[id] = nil
		rtMu.Unlock()
		if rt == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, rt.Stop(ctx))
	}

	for _, id := range ids {
		startNode(id)
	}
	t.Cleanup(func() {
		for _, id := range ids {
			stopNode(id)
		}
	})

	// Wait for initial leader.
	require.Eventually(t, func() bool {
		rtMu.Lock()
		defer rtMu.Unlock()
		for _, id := range ids {
			rt := runtimes[id]
			if rt == nil {
				continue
			}
			st, err := rt.RaftNode().Status(context.Background())
			if err == nil && st.Role.String() == "leader" {
				return true
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond)

	seeds := []string{clientAddrs["n1"], clientAddrs["n2"], clientAddrs["n3"]}
	startEpoch := time.Now()
	var opsMu sync.Mutex
	var history []porcupine.Operation

	const numClients = 4
	keys := []string{"k0", "k1"}

	var stopWorkers atomic.Bool
	var workersWg sync.WaitGroup
	errCh := make(chan error, numClients)
	for cid := range numClients {
		workersWg.Add(1)
		go func(workerID int) {
			defer workersWg.Done()
			cl, err := client.New(client.Options{
				Addrs:       seeds,
				BaseBackoff: 15 * time.Millisecond,
				MaxBackoff:  150 * time.Millisecond,
				MaxAttempts: 16,
				RPCTimeout:  1500 * time.Millisecond,
			})
			if err != nil {
				errCh <- fmt.Errorf("worker %d new client: %w", workerID, err)
				return
			}
			defer func() {
				if cErr := cl.Close(); cErr != nil {
					errCh <- fmt.Errorf("worker %d close client: %w", workerID, cErr)
				}
			}()

			rng := rand.New(rand.NewPCG(uint64(seed+int64(workerID+1)), uint64(seed)^0x7777)) //nolint:gosec // deterministic workload PRNG
			step := 0
			for !stopWorkers.Load() && step < 25 {
				step++
				key := keys[rng.IntN(len(keys))]
				var in KVInput
				var out KVOutput

				callNs := time.Since(startEpoch).Nanoseconds()
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				switch rng.IntN(4) {
				case 0:
					val := fmt.Sprintf("v-%d-%d", workerID, step)
					in = KVInput{Op: OpPut, Key: key, Value: val}
					if _, opErr := cl.Put(ctx, key, []byte(val)); opErr != nil {
						cancel()
						errCh <- fmt.Errorf("run=%d seed=%d worker=%d put: %w", runIdx, seed, workerID, opErr)
						return
					}
				case 1:
					in = KVInput{Op: OpGet, Key: key}
					val, found, opErr := cl.Get(ctx, key)
					if opErr != nil {
						cancel()
						errCh <- fmt.Errorf("run=%d seed=%d worker=%d get: %w", runIdx, seed, workerID, opErr)
						return
					}
					out = KVOutput{Found: found, Value: string(val)}
				case 2:
					in = KVInput{Op: OpDelete, Key: key}
					deleted, opErr := cl.Delete(ctx, key)
					if opErr != nil {
						cancel()
						errCh <- fmt.Errorf("run=%d seed=%d worker=%d delete: %w", runIdx, seed, workerID, opErr)
						return
					}
					out = KVOutput{Deleted: deleted}
				case 3:
					expectPresent := rng.IntN(2) == 1
					expVal := ""
					if expectPresent {
						expVal = fmt.Sprintf("v-%d-%d", rng.IntN(numClients), max(1, step-1))
					}
					newVal := fmt.Sprintf("cas-%d-%d", workerID, step)
					in = KVInput{
						Op:            OpCAS,
						Key:           key,
						Expected:      expVal,
						ExpectPresent: expectPresent,
						Value:         newVal,
					}
					casRes, opErr := cl.CompareAndSwap(ctx, key, []byte(expVal), expectPresent, []byte(newVal))
					if opErr != nil {
						cancel()
						errCh <- fmt.Errorf("run=%d seed=%d worker=%d cas: %w", runIdx, seed, workerID, opErr)
						return
					}
					out = KVOutput{
						Swapped: casRes.Swapped,
						Found:   casRes.KeyExists,
						Value:   string(casRes.CurrentValue),
					}
				}
				cancel()
				retNs := time.Since(startEpoch).Nanoseconds()
				if retNs <= callNs {
					retNs = callNs + 1
				}

				opsMu.Lock()
				history = append(history, porcupine.Operation{
					ClientId: workerID,
					Input:    in,
					Call:     callNs,
					Output:   out,
					Return:   retNs,
				})
				opsMu.Unlock()
			}
		}(cid)
	}

	// Inject a crash + recovery mid-workload while maintaining majority quorum.
	time.Sleep(80 * time.Millisecond)
	idx := int(seed % int64(len(ids)))
	if idx < 0 {
		idx = -idx
	}
	victim := ids[idx]
	stopNode(victim)
	time.Sleep(180 * time.Millisecond)
	startNode(victim)

	workersWg.Wait()
	stopWorkers.Store(true)
	close(errCh)
	for wErr := range errCh {
		require.NoError(t, wErr)
	}

	model := KVModel()
	res, info := porcupine.CheckOperationsVerbose(model, history, 15*time.Second)
	if res != porcupine.Ok {
		htmlName := fmt.Sprintf("porcupine-run-%02d.html", runIdx)
		if visErr := porcupine.VisualizePath(model, info, htmlName); visErr != nil {
			t.Logf("failed to write visualization %s: %v", htmlName, visErr)
		}
		t.Fatalf("linearizability check failed on run=%d RAFTKV_SEED=%d (status=%v, html=%s)", runIdx, seed, res, htmlName)
	}
}
