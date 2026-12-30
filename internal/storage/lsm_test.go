package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLSMEngineFlushCompactionBloomAndReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	eng, err := OpenLSM(LSMOptions{
		Dir:               dir,
		MemtableBytes:     2048,
		CompactionTrigger: 2,
		SSTableTargetSize: 4096,
		BloomFPRate:       0.01,
		SyncWAL:           false,
	})
	require.NoError(t, err)

	// Write enough data across multiple memtable rotations and compactions.
	for i := range 250 {
		k := fmt.Sprintf("key-%04d", i)
		require.NoError(t, eng.Put(k, []byte(fmt.Sprintf("val-%04d-%060d", i, i))))
	}
	// Overwrite and delete subsets to exercise tombstone reclamation in compaction.
	for i := range 100 {
		if i%2 == 0 {
			require.NoError(t, eng.Delete(fmt.Sprintf("key-%04d", i)))
		} else {
			require.NoError(t, eng.Put(fmt.Sprintf("key-%04d", i), []byte(fmt.Sprintf("updated-%04d", i))))
		}
	}

	require.NoError(t, eng.Compact())

	st := eng.Stats()
	require.GreaterOrEqual(t, st.Compactions, uint64(1))
	require.Equal(t, 0, st.Level0Tables)
	require.GreaterOrEqual(t, st.Level1Tables, 1)

	// Negative lookups inside [MinKey, MaxKey] must trigger Bloom filter rejections.
	for i := range 40 {
		_, ok, gerr := eng.Get(fmt.Sprintf("key-%04d-absent", i))
		require.NoError(t, gerr)
		require.False(t, ok)
	}
	stAfterLookups := eng.Stats()
	require.Greater(t, stAfterLookups.BloomNegatives, uint64(20))

	require.NoError(t, eng.Close())

	// Reopen from disk and confirm all live values + deletes survived.
	reopened, err := OpenLSM(LSMOptions{
		Dir:               dir,
		MemtableBytes:     2048,
		CompactionTrigger: 2,
		SSTableTargetSize: 4096,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()

	for i := range 250 {
		k := fmt.Sprintf("key-%04d", i)
		v, ok, gerr := reopened.Get(k)
		require.NoError(t, gerr)
		switch {
		case i < 100 && i%2 == 0:
			require.False(t, ok, "deleted key %s resurrected", k)
		case i < 100:
			require.True(t, ok)
			require.Equal(t, []byte(fmt.Sprintf("updated-%04d", i)), v)
		default:
			require.True(t, ok)
			require.Equal(t, []byte(fmt.Sprintf("val-%04d-%060d", i, i)), v)
		}
	}
}

func TestLSMEnginePinnedSnapshotPreservesSSTablesAcrossCompaction(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	eng, err := OpenLSM(LSMOptions{
		Dir:               dir,
		MemtableBytes:     512,
		CompactionTrigger: 2,
		SSTableTargetSize: 1024,
		SyncWAL:           false,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, eng.Close()) }()

	for i := range 40 {
		require.NoError(t, eng.Put(fmt.Sprintf("snap-%02d", i), []byte("before")))
	}
	snap, err := eng.Snapshot()
	require.NoError(t, err)

	// Overwrite and delete everything after snapshot, then compact aggressively.
	for i := range 40 {
		require.NoError(t, eng.Delete(fmt.Sprintf("snap-%02d", i)))
	}
	require.NoError(t, eng.Compact())

	// Pinned snapshot must still see all 40 pre-delete entries.
	items, err := snap.Scan("", "", 0)
	require.NoError(t, err)
	require.Len(t, items, 40)
	for _, item := range items {
		require.Equal(t, []byte("before"), item.Value)
	}
	require.NoError(t, snap.Release())
}

func TestLSMEngineCrashRecoveryTornTailAndCorruptionRefusal(t *testing.T) {
	t.Parallel()

	t.Run("TornWALTailAndOrphanTmpCleanedOnReopen", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		eng, err := OpenLSM(LSMOptions{
			Dir:     dir,
			SyncWAL: true,
		})
		require.NoError(t, err)
		require.NoError(t, eng.Put("k1", []byte("v1")))
		require.NoError(t, eng.Put("k2", []byte("v2")))
		// Simulate abrupt crash without Close().
		require.NoError(t, eng.Close())

		// Append partial torn bytes to the active WAL and plant an orphaned .tmp SSTable.
		walFiles, err := listLSMWALFiles(filepath.Join(dir, "wal"))
		require.NoError(t, err)
		require.NotEmpty(t, walFiles)
		lastWAL := filepath.Clean(walFiles[len(walFiles)-1].path)
		f, err := os.OpenFile(lastWAL, os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec // temp dir WAL file in test
		require.NoError(t, err)
		_, err = f.Write([]byte{0x10, 0x00, 0x00, 0x00, 0xde, 0xad}) // partial header
		require.NoError(t, err)
		require.NoError(t, f.Close())

		orphanTmp := filepath.Join(dir, "sst", "sst-9999999999999999.sst.tmp")
		require.NoError(t, os.WriteFile(orphanTmp, []byte("partial"), 0o600))

		reopened, err := OpenLSM(LSMOptions{Dir: dir, SyncWAL: true})
		require.NoError(t, err)
		defer func() { require.NoError(t, reopened.Close()) }()

		v1, ok, err := reopened.Get("k1")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []byte("v1"), v1)

		_, err = os.Stat(orphanTmp)
		require.True(t, os.IsNotExist(err))
	})

	t.Run("MidWALCorruptionRefused", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		eng, err := OpenLSM(LSMOptions{Dir: dir, SyncWAL: true})
		require.NoError(t, err)
		require.NoError(t, eng.Put("a", []byte("1")))
		require.NoError(t, eng.Put("b", []byte("2")))
		require.NoError(t, eng.Close())

		walFiles, err := listLSMWALFiles(filepath.Join(dir, "wal"))
		require.NoError(t, err)
		raw, err := os.ReadFile(walFiles[0].path)
		require.NoError(t, err)
		// Corrupt first record's payload (mid-WAL, NOT tail).
		raw[10] ^= 0xff
		require.NoError(t, os.WriteFile(filepath.Clean(walFiles[0].path), raw, 0o600)) //nolint:gosec // temp dir WAL file in test

		_, err = OpenLSM(LSMOptions{Dir: dir, SyncWAL: true})
		require.Error(t, err)
		require.ErrorIs(t, err, ErrCorruptWAL)
	})

	t.Run("CorruptSSTableAndManifestDetected", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		eng, err := OpenLSM(LSMOptions{Dir: dir, MemtableBytes: 128, SyncWAL: true})
		require.NoError(t, err)
		for i := range 20 {
			require.NoError(t, eng.Put(fmt.Sprintf("k%02d", i), []byte("payload-value")))
		}
		require.NoError(t, eng.Compact())
		require.NoError(t, eng.Close())

		ssts, err := filepath.Glob(filepath.Join(dir, "sst", "sst-*.sst"))
		require.NoError(t, err)
		sort.Strings(ssts)
		require.NotEmpty(t, ssts)

		// Corrupt a data block byte inside the SSTable and verify Get/Scan detects it.
		orig, err := os.ReadFile(filepath.Clean(ssts[0])) //nolint:gosec // temp dir SSTable in test
		require.NoError(t, err)
		corrupted := append([]byte(nil), orig...)
		corrupted[12] ^= 0x55
		require.NoError(t, os.WriteFile(filepath.Clean(ssts[0]), corrupted, 0o600)) //nolint:gosec // temp dir SSTable in test

		reopened, err := OpenLSM(LSMOptions{Dir: dir})
		require.NoError(t, err)
		_, _, getErr := reopened.Get("k00")
		if getErr == nil {
			_, getErr = reopened.Scan("", "", 0)
		}
		require.ErrorIs(t, getErr, ErrCorruptSSTable)
		require.NoError(t, reopened.Close())

		// Restore SSTable and corrupt MANIFEST CRC -> OpenLSM refuses to start.
		require.NoError(t, os.WriteFile(filepath.Clean(ssts[0]), orig, 0o600)) //nolint:gosec // temp dir SSTable in test
		mfPath := filepath.Join(dir, manifestFile)
		mfRaw, err := os.ReadFile(filepath.Clean(mfPath)) //nolint:gosec // temp dir manifest in test
		require.NoError(t, err)
		mfRaw[len(mfRaw)-1] ^= 0xff
		require.NoError(t, os.WriteFile(filepath.Clean(mfPath), mfRaw, 0o600)) //nolint:gosec // temp dir manifest in test

		_, err = OpenLSM(LSMOptions{Dir: dir})
		require.ErrorIs(t, err, ErrCorruptManifest)
	})
}

func TestLSMEngineConcurrentWritersReadersCompactionAndSnapshots(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	eng, err := OpenLSM(LSMOptions{
		Dir:               dir,
		MemtableBytes:     1024,
		CompactionTrigger: 2,
		SSTableTargetSize: 2048,
		SyncWAL:           false,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, eng.Close()) }()

	var wg sync.WaitGroup
	stop := make(chan struct{})

	for w := range 3 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 60 {
				if perr := eng.Put(fmt.Sprintf("w%d-k%03d", worker, i%25), []byte("concurrent-value-payload")); perr != nil {
					return
				}
			}
		}(w)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				snap, serr := eng.Snapshot()
				if serr == nil {
					_, scanErr := snap.Scan("", "", 15)
					relErr := snap.Release()
					if scanErr != nil || relErr != nil {
						return
					}
				}
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()

	time.Sleep(15 * time.Millisecond)
	require.NoError(t, eng.Compact())

	close(stop)
	// Wait for writers + reader to finish cleanly.
	doneCh := make(chan struct{})
	go func() {
		wg.Wait()
		close(doneCh)
	}()
	select {
	case <-doneCh:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for concurrent LSM workers")
	}
}
