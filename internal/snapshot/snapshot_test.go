package snapshot

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestSnapshotAtomicSaveLoadAndRetention(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store, err := NewStore(dir, 2, nil)
	require.NoError(t, err)

	_, err = store.LoadLatest()
	require.ErrorIs(t, err, ErrNotFound)

	members := []Member{
		{ID: "n2", RaftAddr: "127.0.0.1:7002", Role: MemberVoter},
		{ID: "n1", RaftAddr: "127.0.0.1:7001", Role: MemberVoter},
		{ID: "n4", RaftAddr: "127.0.0.1:7004", Role: MemberLearner},
	}

	for i := uint64(1); i <= 3; i++ {
		snap := Snapshot{
			Header: Header{
				Index:      i * 100,
				Term:       i,
				Membership: members,
			},
			Body: []byte("kv-state-machine-snapshot-body"),
		}
		path, serr := store.Save(snap)
		require.NoError(t, serr)
		require.FileExists(t, path)
		require.NoFileExists(t, path+".tmp")
	}

	// Only 2 newest snapshots retained.
	files, err := store.List()
	require.NoError(t, err)
	require.Len(t, files, 2)
	require.Equal(t, Filename(3, 300), filepath.Base(files[0]))
	require.Equal(t, Filename(2, 200), filepath.Base(files[1]))

	latest, err := store.LoadLatest()
	require.NoError(t, err)
	require.Equal(t, uint64(300), latest.Header.Index)
	require.Equal(t, uint64(3), latest.Header.Term)
	require.Equal(t, []byte("kv-state-machine-snapshot-body"), latest.Body)
	require.Len(t, latest.Header.Membership, 3)
}

func TestSnapshotFallbackWhenNewestCorrupt(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store, err := NewStore(dir, 3, nil)
	require.NoError(t, err)

	_, err = store.Save(Snapshot{
		Header: Header{Index: 50, Term: 1, Membership: []Member{{ID: "n1", RaftAddr: ":7001"}}},
		Body:   []byte("older-valid-body"),
	})
	require.NoError(t, err)

	newestPath, err := store.Save(Snapshot{
		Header: Header{Index: 100, Term: 2, Membership: []Member{{ID: "n1", RaftAddr: ":7001"}}},
		Body:   []byte("newer-corrupted-body"),
	})
	require.NoError(t, err)

	// Corrupt a byte inside the newest snapshot's body.
	raw, err := os.ReadFile(filepath.Clean(newestPath)) //nolint:gosec // newestPath is created inside t.TempDir()
	require.NoError(t, err)
	raw[len(raw)-2] ^= 0xFF
	require.NoError(t, os.WriteFile(filepath.Clean(newestPath), raw, 0o600)) //nolint:gosec // test fixture in t.TempDir()

	got, err := store.LoadLatest()
	require.NoError(t, err)
	require.Equal(t, uint64(50), got.Header.Index)
	require.Equal(t, uint64(1), got.Header.Term)
	require.Equal(t, []byte("older-valid-body"), got.Body)
}

func TestSnapshotHeaderValidationErrors(t *testing.T) {
	t.Parallel()

	hdr := Header{
		Version:    HeaderVersion,
		Index:      10,
		Term:       2,
		BodyLen:    4,
		BodyCRC32C: 0x12345678,
		Membership: []Member{{ID: "n1", RaftAddr: "localhost:7001", Role: MemberVoter}},
	}
	encoded, err := EncodeHeader(hdr)
	require.NoError(t, err)

	decoded, n, err := DecodeHeader(bytes.NewReader(encoded))
	require.NoError(t, err)
	require.Equal(t, int64(len(encoded)), n)
	require.Equal(t, hdr, decoded)

	// Bad magic.
	badMagic := append([]byte(nil), encoded...)
	badMagic[0] = 'X'
	_, _, err = DecodeHeader(bytes.NewReader(badMagic))
	require.ErrorIs(t, err, ErrCorruptSnapshot)

	// Bad version.
	badVer := append([]byte(nil), encoded...)
	badVer[4] = 99
	_, _, err = DecodeHeader(bytes.NewReader(badVer))
	require.ErrorIs(t, err, ErrCorruptSnapshot)

	// Header CRC mismatch.
	badCRC := append([]byte(nil), encoded...)
	badCRC[len(badCRC)-1] ^= 0x01
	_, _, err = DecodeHeader(bytes.NewReader(badCRC))
	require.ErrorIs(t, err, ErrCorruptSnapshot)
}

func TestSnapshotStoreAndLoadErrors(t *testing.T) {
	t.Parallel()

	_, err := NewStore("", 0, nil)
	require.Error(t, err)

	_, _, ok := ParseFilename("not-a-snapshot.txt")
	require.False(t, ok)

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ignore.txt"), []byte("x"), 0o600))
	store, err := NewStore(dir, 0, nil) // uses DefaultRetain
	require.NoError(t, err)

	path, err := store.Save(Snapshot{
		Header: Header{Index: 1, Term: 1, Membership: []Member{{ID: "n1", RaftAddr: ":7001"}}},
		Body:   []byte("payload"),
	})
	require.NoError(t, err)

	// Append unexpected trailing byte -> LoadFile must fail.
	raw, err := os.ReadFile(filepath.Clean(path)) //nolint:gosec // path created in t.TempDir()
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Clean(path), append(raw, 0x00), 0o600)) //nolint:gosec // test fixture in t.TempDir()
	_, err = LoadFile(path)
	require.ErrorIs(t, err, ErrCorruptSnapshot)

	// Truncate body -> LoadFile must fail.
	require.NoError(t, os.WriteFile(filepath.Clean(path), raw[:len(raw)-2], 0o600)) //nolint:gosec // test fixture in t.TempDir()
	_, err = LoadFile(path)
	require.ErrorIs(t, err, ErrCorruptSnapshot)

	// Fallback returns ErrNotFound when all snapshots are corrupt.
	_, err = store.LoadLatest()
	require.ErrorIs(t, err, ErrNotFound)

	// Missing file error.
	_, err = LoadFile(filepath.Join(dir, "missing.snap"))
	require.Error(t, err)
}

func FuzzDecodeHeader(f *testing.F) {
	hdrBytes, err := EncodeHeader(Header{
		Version:    HeaderVersion,
		Index:      42,
		Term:       3,
		BodyLen:    128,
		BodyCRC32C: 0xDEADBEEF,
		Membership: []Member{
			{ID: "n1", RaftAddr: "127.0.0.1:7001", Role: MemberVoter},
			{ID: "n2", RaftAddr: "127.0.0.1:7002", Role: MemberLearner},
		},
	})
	if err == nil {
		f.Add(hdrBytes)
	}
	f.Add([]byte("RKVS"))
	f.Add([]byte{})

	f.Fuzz(func(_ *testing.T, data []byte) {
		if _, _, err := DecodeHeader(bytes.NewReader(data)); err != nil {
			return
		}
	})
}

func TestSnapshotStoreConcurrentSaveAndPrune(t *testing.T) {
	dir := t.TempDir()
	store, err := NewStore(dir, 2, nil)
	require.NoError(t, err)

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := range uint64(4) {
		wg.Add(1)
		go func(worker uint64) {
			defer wg.Done()
			for i := range uint64(4) {
				// Mix overlapping identical indices (i < 2) and distinct indices (i >= 2)
				// so Store.Save serialization is exercised on both .tmp collisions and pruning.
				idx := i + 1
				if i >= 2 {
					idx = worker*10 + i + 1
				}
				_, sErr := store.Save(Snapshot{
					Header: Header{
						Index:      idx,
						Term:       1,
						Membership: []Member{{ID: "n1", Role: MemberVoter}},
					},
					Body: []byte(fmt.Sprintf("concurrent-snap-%d-%d", worker, i)),
				})
				if sErr != nil {
					errs <- sErr
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		require.NoError(t, e)
	}
	list, err := store.List()
	require.NoError(t, err)
	require.Len(t, list, 2)
	for _, p := range list {
		_, lErr := LoadFile(p)
		require.NoError(t, lErr)
	}
}
