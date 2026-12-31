package linearizability

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/testutil"
	"github.com/roohi147/raftkv/pkg/client"
)

// MultiOpKind identifies operations checked by the global multi-key Porcupine model.
type MultiOpKind uint8

const (
	// MultiPut sets one key to Value.
	MultiPut MultiOpKind = iota + 1
	// MultiDelete deletes one key.
	MultiDelete
	// MultiScanPrefix scans keys starting with Prefix in sorted order.
	MultiScanPrefix
	// MultiScan scans keys in [StartKey, EndKey) bounded by Limit in sorted order.
	MultiScan
	// MultiTxn atomically checks ExpectedKey==ExpectedVal (if ExpectPresent) and applies Writes.
	MultiTxn
)

// MultiInput describes a multi-key or range-query invocation.
type MultiInput struct {
	Op            MultiOpKind
	Key           string
	Value         string
	Prefix        string
	StartKey      string
	EndKey        string
	Limit         int
	ExpectedKey   string
	ExpectedVal   string
	ExpectPresent bool
	Writes        []KVWrite
}

// KVWrite represents a deterministic Put/Delete inside MultiTxn.
type KVWrite struct {
	Key    string
	Value  string
	Delete bool
}

// MultiOutput captures observable outputs for Put, Delete, ScanPrefix, or Txn.
type MultiOutput struct {
	Items     string // canonical "k=v,..." string for slice comparability
	Deleted   bool
	Succeeded bool
	Uncertain bool
}

// encodeMap encodes a map[string]string canonically for Porcupine State/Equal.
func encodeMap(m map[string]string) string {
	if len(m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(';')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(m[k])
	}
	return b.String()
}

func decodeMap(s string) map[string]string {
	m := make(map[string]string)
	if s == "" {
		return m
	}
	for _, part := range strings.Split(s, ";") {
		k, v, ok := strings.Cut(part, "=")
		if ok {
			m[k] = v
		}
	}
	return m
}

func formatScanPairs(items []client.KVPair) string {
	if len(items) == 0 {
		return ""
	}
	var b strings.Builder
	for i, it := range items {
		if i > 0 {
			b.WriteByte(';')
		}
		b.WriteString(it.Key)
		b.WriteByte('=')
		b.Write(it.Value)
	}
	return b.String()
}

func formatEncodedKVMap(m map[string]string, keys []string) string {
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(';')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(m[k])
	}
	return b.String()
}

func prefixScanEncoded(m map[string]string, prefix string) string {
	var keys []string
	for k := range m {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	return formatEncodedKVMap(m, keys)
}

func rangeScanEncoded(m map[string]string, startKey, endKey string, limit int) string {
	var keys []string
	for k := range m {
		if (startKey == "" || k >= startKey) && (endKey == "" || k < endKey) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(';')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(m[k])
	}
	return b.String()
}

// MultiKeyModel returns a Porcupine sequential model covering Put, Delete,
// Scan, ScanPrefix, and atomic multi-key Txn operations across multiple keys.
func MultiKeyModel() porcupine.Model {
	return porcupine.Model{
		Init: func() any { return "" },
		Step: func(state any, input any, output any) (bool, any) {
			sStr, okS := state.(string)
			in, okIn := input.(MultiInput)
			out, okOut := output.(MultiOutput)
			if !okS || !okIn || !okOut {
				return false, state
			}
			m := decodeMap(sStr)

			applyTxn := func() bool {
				cur, exists := m[in.ExpectedKey]
				if in.ExpectedKey != "" {
					if exists != in.ExpectPresent || (in.ExpectPresent && cur != in.ExpectedVal) {
						return false
					}
				}
				for _, w := range in.Writes {
					if w.Delete {
						delete(m, w.Key)
					} else {
						m[w.Key] = w.Value
					}
				}
				return true
			}

			if out.Uncertain {
				switch in.Op {
				case MultiPut:
					m[in.Key] = in.Value
					return true, encodeMap(m)
				case MultiDelete:
					delete(m, in.Key)
					return true, encodeMap(m)
				case MultiScanPrefix, MultiScan:
					return true, sStr
				case MultiTxn:
					applyTxn()
					return true, encodeMap(m)
				default:
					return false, state
				}
			}

			switch in.Op {
			case MultiPut:
				m[in.Key] = in.Value
				return true, encodeMap(m)
			case MultiDelete:
				_, existed := m[in.Key]
				if out.Deleted != existed {
					return false, state
				}
				delete(m, in.Key)
				return true, encodeMap(m)
			case MultiScanPrefix:
				want := prefixScanEncoded(m, in.Prefix)
				return out.Items == want, sStr
			case MultiScan:
				want := rangeScanEncoded(m, in.StartKey, in.EndKey, in.Limit)
				return out.Items == want, sStr
			case MultiTxn:
				ok := applyTxn()
				if out.Succeeded != ok {
					return false, state
				}
				return true, encodeMap(m)
			default:
				return false, state
			}
		},
		Equal: func(s1, s2 any) bool {
			return s1 == s2
		},
		DescribeOperation: func(input, output any) string {
			in, okIn := input.(MultiInput)
			out, okOut := output.(MultiOutput)
			if !okIn || !okOut {
				return "invalid"
			}
			suffix := ""
			if out.Uncertain {
				suffix = " [uncertain]"
			}
			switch in.Op {
			case MultiPut:
				return fmt.Sprintf("Put(%q, %q)%s", in.Key, in.Value, suffix)
			case MultiDelete:
				return fmt.Sprintf("Delete(%q) -> %t%s", in.Key, out.Deleted, suffix)
			case MultiScanPrefix:
				return fmt.Sprintf("ScanPrefix(%q) -> [%s]%s", in.Prefix, out.Items, suffix)
			case MultiScan:
				return fmt.Sprintf("Scan(%q..%q,%d) -> [%s]%s", in.StartKey, in.EndKey, in.Limit, out.Items, suffix)
			case MultiTxn:
				return fmt.Sprintf("Txn(exp %q=%q/%t, %d writes) -> %t%s",
					in.ExpectedKey, in.ExpectedVal, in.ExpectPresent, len(in.Writes), out.Succeeded, suffix)
			default:
				return "unknown"
			}
		},
	}
}

func TestMultiKeyModelRejectsPartialTxnOrStaleScan(t *testing.T) {
	t.Parallel()
	model := MultiKeyModel()

	valid := []porcupine.Operation{
		{
			ClientId: 0,
			Input: MultiInput{
				Op: MultiTxn,
				Writes: []KVWrite{
					{Key: "p-1", Value: "a"},
					{Key: "p-2", Value: "b"},
				},
			},
			Call:   0,
			Output: MultiOutput{Succeeded: true},
			Return: 10,
		},
		{
			ClientId: 1,
			Input:    MultiInput{Op: MultiScanPrefix, Prefix: "p-"},
			Call:     15,
			Output:   MultiOutput{Items: "p-1=a;p-2=b"},
			Return:   25,
		},
	}
	res, _ := porcupine.CheckOperationsVerbose(model, valid, 5*time.Second)
	require.Equal(t, porcupine.Ok, res)

	// Torn read seeing p-1=a without p-2=b must be rejected as Illegal.
	torn := []porcupine.Operation{
		valid[0],
		{
			ClientId: 1,
			Input:    MultiInput{Op: MultiScanPrefix, Prefix: "p-"},
			Call:     15,
			Output:   MultiOutput{Items: "p-1=a"},
			Return:   25,
		},
	}
	badRes, _ := porcupine.CheckOperationsVerbose(model, torn, 5*time.Second)
	require.Equal(t, porcupine.Illegal, badRes)
}

func TestLinearizabilityMultiKeyScanAndTxnChaos(t *testing.T) {
	baseSeed := testSeed(t)
	t.Run("crash-snapshot", func(t *testing.T) {
		runMultiKeyChaos(t, baseSeed, false)
	})
	t.Run("delay-partition", func(t *testing.T) {
		runMultiKeyChaos(t, baseSeed+1, true)
	})
}

func runMultiKeyChaos(t *testing.T, seed int64, useDelayPartition bool) {
	t.Helper()
	ids := []string{"n1", "n2", "n3"}
	realRaftAddrs := make(map[string]string, 3)
	clientAddrs := make(map[string]string, 3)
	adminAddrs := make(map[string]string, 3)
	for _, id := range ids {
		realRaftAddrs[id] = testutil.FreeAddr(t)
		clientAddrs[id] = testutil.FreeAddr(t)
		adminAddrs[id] = testutil.FreeAddr(t)
	}

	var mesh *tcpProxyMesh
	peersByID := make(map[string][]string, 3)
	snapThresh := 35
	if useDelayPartition {
		mesh = newTCPProxyMesh(t, ids, realRaftAddrs)
		mesh.SetDelay(8 * time.Millisecond)
		for _, id := range ids {
			peersByID[id] = mesh.PeersFor(id)
		}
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
		uncertain []struct {
			clientID int
			input    MultiInput
			callNs   int64
		}
	)

	const numClients = 3
	const opsPerClient = 45 // 135 concurrent ops keeps global MultiKeyModel Porcupine check fast & thorough
	keys := []string{"p-0", "p-1", "p-2"}

	var wg sync.WaitGroup
	errCh := make(chan error, numClients)
	for cid := range numClients {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			cl, err := client.New(client.Options{
				Addrs:       seeds,
				BaseBackoff: 15 * time.Millisecond,
				MaxBackoff:  120 * time.Millisecond,
				MaxAttempts: 6,
				RPCTimeout:  500 * time.Millisecond,
			})
			if err != nil {
				errCh <- err
				return
			}
			defer func() {
				if cerr := cl.Close(); cerr != nil {
					t.Logf("worker %d close client: %v", workerID, cerr)
				}
			}()

			rng := rand.New(rand.NewPCG(uint64(seed+int64(workerID)*97+13), uint64(workerID+1))) //nolint:gosec // deterministic seeded worker PRNG
			for step := range opsPerClient {
				callNs := time.Since(startEpoch).Nanoseconds()
				ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)

				var in MultiInput
				var out MultiOutput
				var opErr error

				switch rng.IntN(6) {
				case 0:
					k := keys[rng.IntN(len(keys))]
					v := fmt.Sprintf("w%d-%d", workerID, step)
					in = MultiInput{Op: MultiPut, Key: k, Value: v}
					_, opErr = cl.Put(ctx, k, []byte(v))
				case 1:
					k := keys[rng.IntN(len(keys))]
					in = MultiInput{Op: MultiDelete, Key: k}
					var deleted bool
					deleted, opErr = cl.Delete(ctx, k)
					out = MultiOutput{Deleted: deleted}
				case 2:
					in = MultiInput{Op: MultiScanPrefix, Prefix: "p-"}
					scanRes, sErr := cl.ScanPrefix(ctx, "p-", client.ScanOptions{Limit: 100})
					opErr = sErr
					if opErr == nil {
						out = MultiOutput{Items: formatScanPairs(scanRes.Items)}
					}
				case 3:
					in = MultiInput{Op: MultiScan, StartKey: "p-0", EndKey: "p-2", Limit: 10}
					scanRes, sErr := cl.Scan(ctx, client.ScanOptions{StartKey: "p-0", EndKey: "p-2", Limit: 10})
					opErr = sErr
					if opErr == nil {
						out = MultiOutput{Items: formatScanPairs(scanRes.Items)}
					}
				case 4:
					v1 := fmt.Sprintf("t%d-%d", workerID, step)
					v2 := fmt.Sprintf("u%d-%d", workerID, step)
					in = MultiInput{
						Op: MultiTxn,
						Writes: []KVWrite{
							{Key: "p-0", Value: v1},
							{Key: "p-1", Value: v2},
						},
					}
					var txRes client.TxnResult
					txRes, opErr = cl.BeginTxn().
						Put("p-0", []byte(v1)).
						Put("p-1", []byte(v2)).
						Commit(ctx)
					if opErr == nil {
						out = MultiOutput{Succeeded: txRes.Succeeded}
					}
				case 5:
					v1 := fmt.Sprintf("c%d-%d", workerID, step)
					v2 := fmt.Sprintf("d%d-%d", workerID, step)
					// Use deterministic IfAbsent("p-0") -> populate (p-0, p-1) atomically.
					in = MultiInput{
						Op:            MultiTxn,
						ExpectedKey:   "p-0",
						ExpectPresent: false,
						Writes: []KVWrite{
							{Key: "p-0", Value: v1},
							{Key: "p-1", Value: v2},
						},
					}
					var txRes client.TxnResult
					txRes, opErr = cl.BeginTxn().
						IfAbsent("p-0").
						Put("p-0", []byte(v1)).
						Put("p-1", []byte(v2)).
						Commit(ctx)
					if opErr == nil {
						out = MultiOutput{Succeeded: txRes.Succeeded}
					}
				}
				cancel()

				if opErr != nil {
					opsMu.Lock()
					uncertain = append(uncertain, struct {
						clientID int
						input    MultiInput
						callNs   int64
					}{clientID: workerID, input: in, callNs: callNs})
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

	time.Sleep(150 * time.Millisecond)
	leader := pc.WaitLeader(5 * time.Second)
	if useDelayPartition {
		mesh.Isolate(leader)
		time.Sleep(450 * time.Millisecond)
		pc.WaitLeader(5 * time.Second)
		mesh.SetDelay(0)
		mesh.Heal()
	} else {
		pc.KillNode(leader)
		pc.WaitLeader(5 * time.Second)
		time.Sleep(150 * time.Millisecond)
		pc.StartNode(leader)
	}

	wg.Wait()
	close(errCh)
	for werr := range errCh {
		require.NoError(t, werr)
	}

	endNs := time.Since(startEpoch).Nanoseconds() + 1
	for _, op := range history {
		if op.Return >= endNs {
			endNs = op.Return + 1
		}
	}
	for _, u := range uncertain {
		history = append(history, porcupine.Operation{
			ClientId: u.clientID,
			Input:    u.input,
			Call:     u.callNs,
			Output:   MultiOutput{Uncertain: true},
			Return:   endNs,
		})
	}

	model := MultiKeyModel()
	res, info := porcupine.CheckOperationsVerbose(model, history, 20*time.Second)
	t.Logf("multiop linearizability seed=%d delay_partition=%t ops=%d uncertain=%d result=%v",
		seed, useDelayPartition, len(history), len(uncertain), res)
	if res != porcupine.Ok {
		htmlName := "porcupine-multiop.html"
		if visErr := porcupine.VisualizePath(model, info, htmlName); visErr != nil {
			t.Logf("visualize error: %v", visErr)
		}
		t.Fatalf("multi-key Scan+Txn linearizability failed (RAFTKV_SEED=%d delay_partition=%t res=%v html=%s)",
			seed, useDelayPartition, res, htmlName)
	}
}
