package linearizability

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/roohi147/raftkv/pkg/client"
)

var longChaos = flag.Bool("long-chaos", false, "run full 20-iteration real-process linearizability chaos suite")

func TestMain(m *testing.M) {
	code := m.Run()
	cleanupServerBinary()
	if code == 0 {
		if err := goleak.Find(); err != nil {
			fmt.Fprintf(os.Stderr, "goleak: %v\n", err)
			os.Exit(1)
		}
	}
	os.Exit(code)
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

func TestLinearizabilityModelTimedOutCASRequiresUncertainSupport(t *testing.T) {
	t.Parallel()
	model := KVModel()

	// 1. Timed-out CAS that took effect on the server and was later observed.
	tookEffect := []porcupine.Operation{
		{ClientId: 0, Input: KVInput{Op: OpPut, Key: "x", Value: "1"}, Call: 0, Output: KVOutput{}, Return: 10},
		{ClientId: 1, Input: KVInput{Op: OpCAS, Key: "x", Expected: "1", ExpectPresent: true, Value: "2"}, Call: 15, Output: KVOutput{Uncertain: true}, Return: 100},
		{ClientId: 2, Input: KVInput{Op: OpGet, Key: "x"}, Call: 20, Output: KVOutput{Found: true, Value: "2"}, Return: 30},
	}
	res, _ := porcupine.CheckOperationsVerbose(model, tookEffect, 5*time.Second)
	require.Equal(t, porcupine.Ok, res)

	// 2. Timed-out Put/Delete/CAS that NEVER took effect (later Get still sees "1").
	neverHappened := []porcupine.Operation{
		{ClientId: 0, Input: KVInput{Op: OpPut, Key: "x", Value: "1"}, Call: 0, Output: KVOutput{}, Return: 10},
		{ClientId: 1, Input: KVInput{Op: OpPut, Key: "x", Value: "2"}, Call: 15, Output: KVOutput{Uncertain: true}, Return: 100},
		{ClientId: 2, Input: KVInput{Op: OpDelete, Key: "x"}, Call: 18, Output: KVOutput{Uncertain: true}, Return: 100},
		{ClientId: 3, Input: KVInput{Op: OpGet, Key: "x"}, Call: 25, Output: KVOutput{Found: true, Value: "1"}, Return: 35},
	}
	res, _ = porcupine.CheckOperationsVerbose(model, neverHappened, 5*time.Second)
	require.Equal(t, porcupine.Ok, res)

	// 3. A read BEFORE an uncertain write's Call time must STILL be rejected as Illegal.
	retroactive := []porcupine.Operation{
		{ClientId: 0, Input: KVInput{Op: OpPut, Key: "x", Value: "1"}, Call: 0, Output: KVOutput{}, Return: 10},
		{ClientId: 1, Input: KVInput{Op: OpGet, Key: "x"}, Call: 12, Output: KVOutput{Found: true, Value: "2"}, Return: 14},
		{ClientId: 2, Input: KVInput{Op: OpCAS, Key: "x", Expected: "1", ExpectPresent: true, Value: "2"}, Call: 20, Output: KVOutput{Uncertain: true}, Return: 100},
	}
	res, _ = porcupine.CheckOperationsVerbose(model, retroactive, 5*time.Second)
	require.Equal(t, porcupine.Illegal, res)
}

func TestLinearizabilityChaos20Runs(t *testing.T) {
	baseSeed := testSeed(t)
	runs := 3
	if *longChaos {
		runs = 20
	}

	for runIdx := range runs {
		runSeed := baseSeed + int64(runIdx)
		t.Run(fmt.Sprintf("run-%02d", runIdx), func(t *testing.T) {
			verifyChaosLinearizabilityRun(t, runIdx, runSeed)
		})
	}
}

type uncertainRecord struct {
	clientID int
	input    KVInput
	callNs   int64
}

func verifyChaosLinearizabilityRun(t *testing.T, runIdx int, seed int64) {
	t.Helper()

	ids := []string{"n1", "n2", "n3"}
	realRaftAddrs := make(map[string]string, 3)
	clientAddrs := make(map[string]string, 3)
	adminAddrs := make(map[string]string, 3)
	for _, id := range ids {
		realRaftAddrs[id] = freeAddr(t)
		clientAddrs[id] = freeAddr(t)
		adminAddrs[id] = freeAddr(t)
	}

	// Alternate chaos modes cleanly:
	// - mode 0: separate-process SIGKILL leader crash & snapshot restart recovery
	// - mode 1: symmetric TCP network partition isolating the leader + heal
	// - mode 2: combined symmetric TCP network partition + leader SIGKILL & restart
	mode := runIdx % 3
	usePartition := mode == 1 || mode == 2
	useSIGKILL := mode == 0 || mode == 2

	var mesh *tcpProxyMesh
	peersByID := make(map[string][]string, 3)
	snapThresh := 200
	if usePartition {
		mesh = newTCPProxyMesh(t, ids, realRaftAddrs)
		for _, id := range ids {
			peersByID[id] = mesh.PeersFor(id)
		}
		// Keep InstallSnapshot disabled on proxy-routed partition runs so
		// membership sync never overwrites a node's per-edge proxy routes.
		snapThresh = 10000
	} else {
		sharedPeers := make([]string, 0, 3)
		for _, id := range ids {
			sharedPeers = append(sharedPeers, fmt.Sprintf("%s=%s", id, realRaftAddrs[id]))
		}
		for _, id := range ids {
			peersByID[id] = sharedPeers
		}
	}

	pc := newProcessCluster(t, ids, realRaftAddrs, clientAddrs, adminAddrs, peersByID, snapThresh)
	for _, id := range ids {
		pc.StartNode(id)
	}
	pc.WaitLeader(8 * time.Second)

	seeds := []string{clientAddrs["n1"], clientAddrs["n2"], clientAddrs["n3"]}
	startEpoch := time.Now()
	var (
		opsMu     sync.Mutex
		history   []porcupine.Operation
		uncertain []uncertainRecord
	)

	const numClients = 6
	const opsPerClient = 180 // 1,080 total ops per run across 24 keys
	const numKeys = 24
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = fmt.Sprintf("k%02d", i)
	}

	var workersWg sync.WaitGroup
	errCh := make(chan error, numClients)
	for cid := range numClients {
		workersWg.Add(1)
		go func(workerID int) {
			defer workersWg.Done()
			cl, err := client.New(client.Options{
				Addrs:       seeds,
				BaseBackoff: 15 * time.Millisecond,
				MaxBackoff:  120 * time.Millisecond,
				MaxAttempts: 6,
				RPCTimeout:  450 * time.Millisecond,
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
			for step := 1; step <= opsPerClient; step++ {
				key := keys[rng.IntN(len(keys))]
				var in KVInput
				var out KVOutput
				var opErr error

				callNs := time.Since(startEpoch).Nanoseconds()
				ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
				switch rng.IntN(4) {
				case 0:
					val := fmt.Sprintf("v-%d-%d", workerID, step)
					in = KVInput{Op: OpPut, Key: key, Value: val}
					_, opErr = cl.Put(ctx, key, []byte(val))
				case 1:
					in = KVInput{Op: OpGet, Key: key}
					val, found, gErr := cl.Get(ctx, key)
					opErr = gErr
					if opErr == nil {
						out = KVOutput{Found: found, Value: string(val)}
					}
				case 2:
					in = KVInput{Op: OpDelete, Key: key}
					deleted, dErr := cl.Delete(ctx, key)
					opErr = dErr
					if opErr == nil {
						out = KVOutput{Deleted: deleted}
					}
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
					casRes, cErr := cl.CompareAndSwap(ctx, key, []byte(expVal), expectPresent, []byte(newVal))
					opErr = cErr
					if opErr == nil {
						out = KVOutput{
							Swapped: casRes.Swapped,
							Found:   casRes.KeyExists,
							Value:   string(casRes.CurrentValue),
						}
					}
				}
				cancel()

				if opErr != nil {
					// Record timed-out / failed in-flight operations as uncertain over
					// [Call, endNs] so Porcupine checks every possible post-Call linearization.
					opsMu.Lock()
					uncertain = append(uncertain, uncertainRecord{
						clientID: workerID,
						input:    in,
						callNs:   callNs,
					})
					opsMu.Unlock()
					continue
				}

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

	// Inject leader faults mid-workload while keeping majority quorum healthy.
	time.Sleep(150 * time.Millisecond)
	if usePartition {
		leader := pc.WaitLeader(5 * time.Second)
		mesh.Isolate(leader)
		time.Sleep(350 * time.Millisecond)
		mesh.Heal()
		pc.WaitLeader(5 * time.Second)
	}
	if useSIGKILL {
		leader := pc.WaitLeader(5 * time.Second)
		pc.KillNode(leader)
		pc.WaitLeader(5 * time.Second)
		time.Sleep(150 * time.Millisecond)
		pc.StartNode(leader)
	}

	workersWg.Wait()
	close(errCh)
	for wErr := range errCh {
		require.NoError(t, wErr)
	}

	endNs := time.Since(startEpoch).Nanoseconds() + 1
	for _, op := range history {
		if op.Return >= endNs {
			endNs = op.Return + 1
		}
	}
	completedOps := len(history)
	uncertainOps := len(uncertain)
	for _, u := range uncertain {
		history = append(history, porcupine.Operation{
			ClientId: u.clientID,
			Input:    u.input,
			Call:     u.callNs,
			Output:   KVOutput{Uncertain: true},
			Return:   endNs,
		})
	}

	require.GreaterOrEqual(t, len(history), 1000, "run=%d RAFTKV_SEED=%d produced too few operations", runIdx, seed)
	require.GreaterOrEqual(t, completedOps, 700, "run=%d RAFTKV_SEED=%d completed too few operations (%d completed, %d uncertain)", runIdx, seed, completedOps, uncertainOps)

	model := KVModel()
	checkStart := time.Now()
	res, info := porcupine.CheckOperationsVerbose(model, history, 20*time.Second)
	t.Logf("run=%02d mode=%d seed=%d ops=%d (completed=%d uncertain=%d) porcupine=%s result=%v",
		runIdx, mode, seed, len(history), completedOps, uncertainOps, time.Since(checkStart).Round(time.Millisecond), res)
	if res != porcupine.Ok {
		htmlName := fmt.Sprintf("porcupine-run-%02d.html", runIdx)
		if visErr := porcupine.VisualizePath(model, info, htmlName); visErr != nil {
			t.Logf("failed to write visualization %s: %v", htmlName, visErr)
		}
		t.Fatalf("linearizability check failed on run=%d RAFTKV_SEED=%d (ops=%d completed=%d uncertain=%d status=%v html=%s)",
			runIdx, seed, len(history), completedOps, uncertainOps, res, htmlName)
	}
}
