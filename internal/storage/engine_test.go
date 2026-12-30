package storage

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func runEngineContractTests(t *testing.T, newEngine func(t *testing.T) Engine) {
	t.Helper()

	t.Run("PutGetDeleteAndEmptyKey", func(t *testing.T) {
		eng := newEngine(t)
		defer func() { require.NoError(t, eng.Close()) }()

		require.ErrorIs(t, eng.Put("", []byte("v")), ErrInvalidKey)
		_, _, err := eng.Get("")
		require.ErrorIs(t, err, ErrInvalidKey)
		require.ErrorIs(t, eng.Delete(""), ErrInvalidKey)

		require.NoError(t, eng.Put("alpha", []byte("one")))
		require.NoError(t, eng.Put("beta", []byte("two")))
		require.NoError(t, eng.Put("emptyval", []byte{}))

		v, ok, err := eng.Get("alpha")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []byte("one"), v)

		// Returned value must be a safe copy.
		v[0] = 'X'
		v2, ok2, err := eng.Get("alpha")
		require.NoError(t, err)
		require.True(t, ok2)
		require.Equal(t, []byte("one"), v2)

		ev, ok, err := eng.Get("emptyval")
		require.NoError(t, err)
		require.True(t, ok)
		require.Empty(t, ev)

		require.NoError(t, eng.Delete("alpha"))
		_, ok, err = eng.Get("alpha")
		require.NoError(t, err)
		require.False(t, ok)
	})

	t.Run("OrderedScanPrefixCursorAndReverse", func(t *testing.T) {
		eng := newEngine(t)
		defer func() { require.NoError(t, eng.Close()) }()

		keys := []string{"a/1", "a/2", "a/3", "a/4", "b/1", "c/1"}
		for _, k := range keys {
			require.NoError(t, eng.Put(k, []byte("val-"+k)))
		}
		require.NoError(t, eng.Delete("a/3"))

		items, err := eng.Scan("a/", "b/", 0)
		require.NoError(t, err)
		require.Equal(t, []KVPair{
			{Key: "a/1", Value: []byte("val-a/1")},
			{Key: "a/2", Value: []byte("val-a/2")},
			{Key: "a/4", Value: []byte("val-a/4")},
		}, items)

		// Paginated prefix scan (limit 2).
		p1, err := eng.ScanOpts(ScanOptions{Prefix: "a/", Limit: 2})
		require.NoError(t, err)
		require.True(t, p1.HasMore)
		require.Equal(t, "a/2", p1.NextCursor)
		require.Len(t, p1.Items, 2)

		p2, err := eng.ScanOpts(ScanOptions{Prefix: "a/", Cursor: p1.NextCursor, Limit: 2})
		require.NoError(t, err)
		require.False(t, p2.HasMore)
		require.Equal(t, []KVPair{{Key: "a/4", Value: []byte("val-a/4")}}, p2.Items)

		// Reverse scan with pagination.
		r1, err := eng.ScanOpts(ScanOptions{Prefix: "a/", Limit: 2, Reverse: true})
		require.NoError(t, err)
		require.True(t, r1.HasMore)
		require.Equal(t, []KVPair{
			{Key: "a/4", Value: []byte("val-a/4")},
			{Key: "a/2", Value: []byte("val-a/2")},
		}, r1.Items)

		r2, err := eng.ScanOpts(ScanOptions{Prefix: "a/", Cursor: r1.NextCursor, Limit: 2, Reverse: true})
		require.NoError(t, err)
		require.False(t, r2.HasMore)
		require.Equal(t, []KVPair{{Key: "a/1", Value: []byte("val-a/1")}}, r2.Items)
	})

	t.Run("SystemNamespaceIsolationAndApplyBatch", func(t *testing.T) {
		eng := newEngine(t)
		defer func() { require.NoError(t, eng.Close()) }()

		require.NoError(t, eng.ApplyBatch([]WriteOp{
			{System: false, Key: "meta", Value: []byte("user-val")},
			{System: true, Key: "meta", Value: []byte("sys-val")},
			{System: true, Key: "dedup/c1", Value: []byte("seq1")},
			{System: false, Key: "k1", Value: []byte("v1")},
		}))

		uv, ok, err := eng.Get("meta")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []byte("user-val"), uv)

		sv, ok, err := eng.GetSystem("meta")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []byte("sys-val"), sv)

		sysList, err := eng.ScanSystem("dedup/")
		require.NoError(t, err)
		require.Equal(t, []KVPair{{Key: "dedup/c1", Value: []byte("seq1")}}, sysList)
	})

	t.Run("SnapshotIsolationAndReplaceAll", func(t *testing.T) {
		eng := newEngine(t)
		defer func() { require.NoError(t, eng.Close()) }()

		require.NoError(t, eng.Put("k1", []byte("v1")))
		require.NoError(t, eng.Put("k2", []byte("v2")))

		snap, err := eng.Snapshot()
		require.NoError(t, err)

		// Mutate live engine after snapshot.
		require.NoError(t, eng.Put("k1", []byte("v1-mutated")))
		require.NoError(t, eng.Delete("k2"))
		require.NoError(t, eng.Put("k3", []byte("v3-after")))

		snapItems, err := snap.Scan("", "", 0)
		require.NoError(t, err)
		require.Equal(t, []KVPair{
			{Key: "k1", Value: []byte("v1")},
			{Key: "k2", Value: []byte("v2")},
		}, snapItems)
		require.NoError(t, snap.Release())

		require.NoError(t, eng.ReplaceAll(
			[]KVPair{{Key: "restored", Value: []byte("yes")}},
			[]KVPair{{Key: "applied_idx", Value: []byte("42")}},
		))
		_, ok, err := eng.Get("k1")
		require.NoError(t, err)
		require.False(t, ok)
		rv, ok, err := eng.Get("restored")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []byte("yes"), rv)
		sv, ok, err := eng.GetSystem("applied_idx")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []byte("42"), sv)
	})
}

func TestMemoryEngineContract(t *testing.T) {
	t.Parallel()
	runEngineContractTests(t, func(_ *testing.T) Engine {
		return NewMemoryEngine()
	})
}

func TestLSMEngineContract(t *testing.T) {
	t.Parallel()
	runEngineContractTests(t, func(t *testing.T) Engine {
		eng, err := OpenLSM(LSMOptions{
			Dir:               t.TempDir(),
			MemtableBytes:     1024,
			CompactionTrigger: 2,
			SyncWAL:           true,
		})
		require.NoError(t, err)
		return eng
	})
}

func TestEngineDifferentialAgainstReferenceMap(t *testing.T) {
	t.Parallel()

	engines := []struct {
		name string
		new  func(t *testing.T) Engine
	}{
		{
			name: "memory",
			new:  func(_ *testing.T) Engine { return NewMemoryEngine() },
		},
		{
			name: "lsm",
			new: func(t *testing.T) Engine {
				eng, err := OpenLSM(LSMOptions{
					Dir:               t.TempDir(),
					MemtableBytes:     1024,
					CompactionTrigger: 2,
					SSTableTargetSize: 2048,
					SyncWAL:           false,
				})
				require.NoError(t, err)
				return eng
			},
		},
	}

	for _, tc := range engines {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			eng := tc.new(t)
			defer func() { require.NoError(t, eng.Close()) }()

			ref := make(map[string][]byte)
			rng := rand.New(rand.NewPCG(20261230, 42)) //nolint:gosec // deterministic seeded differential test PRNG
			var heldSnap StorageSnapshot
			var heldRef map[string][]byte

			for step := range 800 {
				k := fmt.Sprintf("k-%03d", rng.IntN(90))
				switch op := rng.IntN(10); {
				case op < 5:
					val := []byte(fmt.Sprintf("v-%d-%s", step, strings.Repeat("x", rng.IntN(64))))
					require.NoError(t, eng.Put(k, val))
					ref[k] = val
				case op < 7:
					require.NoError(t, eng.Delete(k))
					delete(ref, k)
				case op == 7:
					got, ok, err := eng.Get(k)
					require.NoError(t, err)
					want, wOk := ref[k]
					require.Equal(t, wOk, ok)
					if wOk {
						require.Equal(t, want, got)
					}
				case op == 8:
					if heldSnap == nil {
						var err error
						heldSnap, err = eng.Snapshot()
						require.NoError(t, err)
						heldRef = make(map[string][]byte, len(ref))
						for rk, rv := range ref {
							heldRef[rk] = append([]byte(nil), rv...)
						}
					} else {
						snapItems, err := heldSnap.Scan("", "", 0)
						require.NoError(t, err)
						assertMatchesRef(t, heldRef, snapItems, false)
						require.NoError(t, heldSnap.Release())
						heldSnap = nil
					}
				default:
					res, err := eng.ScanOpts(ScanOptions{Start: "k-020", End: "k-070", Reverse: step%2 == 0})
					require.NoError(t, err)
					sub := make(map[string][]byte)
					for rk, rv := range ref {
						if rk >= "k-020" && rk < "k-070" {
							sub[rk] = rv
						}
					}
					assertMatchesRef(t, sub, res.Items, step%2 == 0)
				}
			}
			if heldSnap != nil {
				require.NoError(t, heldSnap.Release())
			}
			all, err := eng.Scan("", "", 0)
			require.NoError(t, err)
			assertMatchesRef(t, ref, all, false)
		})
	}
}

func assertMatchesRef(t *testing.T, ref map[string][]byte, items []KVPair, reverse bool) {
	t.Helper()
	keys := make([]string, 0, len(ref))
	for k := range ref {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if reverse {
		for i, j := 0, len(keys)-1; i < j; i, j = i+1, j-1 {
			keys[i], keys[j] = keys[j], keys[i]
		}
	}
	require.Len(t, items, len(keys))
	for i, k := range keys {
		require.Equal(t, k, items[i].Key)
		require.Equal(t, ref[k], items[i].Value)
	}
}
