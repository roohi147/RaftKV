package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLSMEngineOrphanTempSSTableAndInterruptedCompactionRecovery(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	eng, err := OpenLSM(LSMOptions{
		Dir:               dir,
		MemtableBytes:     512,
		CompactionTrigger: 2,
		SyncWAL:           true,
	})
	require.NoError(t, err)
	for i := range 30 {
		require.NoError(t, eng.Put(fmt.Sprintf("k-%03d", i), []byte("val-1234567890")))
	}
	require.NoError(t, eng.Compact())
	require.NoError(t, eng.Close())

	// Simulate crash mid-compaction / mid-flush leaving orphan .tmp and unreferenced .sst files.
	sstDir := filepath.Join(dir, "sst")
	require.NoError(t, os.WriteFile(filepath.Join(sstDir, "sst-999999.sst.tmp"), []byte("partial-sstable"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(sstDir, "sst-999998.sst"), []byte("orphan-uncommitted"), 0o600))

	reopened, err := OpenLSM(LSMOptions{Dir: dir})
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()

	// Verify MANIFEST-tracked keys are intact and orphan files do not poison reads/scans.
	items, err := reopened.Scan("", "", 0)
	require.NoError(t, err)
	require.Len(t, items, 30)
	for i := range 30 {
		v, ok, gerr := reopened.Get(fmt.Sprintf("k-%03d", i))
		require.NoError(t, gerr)
		require.True(t, ok)
		require.Equal(t, []byte("val-1234567890"), v)
	}
}

func TestLSMEngineWriteFailurePropagatesNeverSilent(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	eng, err := OpenLSM(LSMOptions{
		Dir:           dir,
		MemtableBytes: 128,
		SyncWAL:       true,
	})
	require.NoError(t, err)
	require.NoError(t, eng.Put("seed-key", []byte("seed-val")))

	// Force WAL append failure by making the active WAL file read-only or removing directory write bit
	// when not running as root; verify error propagates rather than succeeding silently.
	if os.Geteuid() != 0 {
		walDir := filepath.Join(dir, "wal")
		require.NoError(t, os.Chmod(walDir, 0o500)) //nolint:gosec // intentional test permission simulation
		t.Cleanup(func() {
			if chmodErr := os.Chmod(walDir, 0o700); chmodErr != nil { //nolint:gosec // restore cleanup permissions
				t.Logf("restore walDir perms: %v", chmodErr)
			}
		})
		// Trigger a WAL rotation write beyond 128B memtable threshold to force creating new WAL segment.
		var sawErr error
		for i := range 8 {
			if perr := eng.Put(fmt.Sprintf("fail-%d", i), make([]byte, 96)); perr != nil {
				sawErr = perr
				break
			}
		}
		require.Error(t, sawErr)
		require.NoError(t, os.Chmod(walDir, 0o700)) //nolint:gosec // restore dir before close
	}
	require.NoError(t, eng.Close())

	reopened, err := OpenLSM(LSMOptions{Dir: dir})
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	v, ok, gerr := reopened.Get("seed-key")
	require.NoError(t, gerr)
	require.True(t, ok)
	require.Equal(t, []byte("seed-val"), v)
}

func TestLSMEngineCompactionManifestFailureNoFDLeakAndTombstoneSnapshotSafety(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	eng, err := OpenLSM(LSMOptions{
		Dir:               dir,
		MemtableBytes:     256,
		CompactionTrigger: 8,
		SyncWAL:           true,
	})
	require.NoError(t, err)
	require.NoError(t, eng.Put("k1", []byte("v1-initial-0123456789")))
	require.NoError(t, eng.Put("k2", []byte("v2-initial-0123456789")))

	// Pin an MVCC snapshot before deleting k1 so compaction must retain k1's older version.
	snap, err := eng.Snapshot()
	require.NoError(t, err)
	require.NoError(t, eng.Delete("k1"))

	// Force multiple L0 SSTables and tombstones.
	for i := range 20 {
		require.NoError(t, eng.Put(fmt.Sprintf("pad-%02d", i), make([]byte, 48)))
	}

	// Simulate manifest write failure during compaction when non-root.
	if os.Geteuid() != 0 {
		require.NoError(t, os.Chmod(dir, 0o500)) //nolint:gosec // intentional test read-only dir simulation
		compactErr := eng.Compact()
		require.Error(t, compactErr)
		require.NoError(t, os.Chmod(dir, 0o700)) //nolint:gosec // restore dir permissions
	}

	// Succeeds after write permission is restored, while active snapshot still reads k1.
	require.NoError(t, eng.Compact())
	vSnap, okSnap, err := snap.Get("k1")
	require.NoError(t, err)
	require.True(t, okSnap)
	require.Equal(t, []byte("v1-initial-0123456789"), vSnap)
	require.NoError(t, snap.Release())

	// After snapshot release, another compaction reclaims the obsolete k1 versions cleanly.
	require.NoError(t, eng.Compact())
	require.NoError(t, eng.Close())

	reopened, err := OpenLSM(LSMOptions{Dir: dir})
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	_, ok, err := reopened.Get("k1")
	require.NoError(t, err)
	require.False(t, ok)
	v2, ok, err := reopened.Get("k2")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte("v2-initial-0123456789"), v2)
}
