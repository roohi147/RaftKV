package kv

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/storage"
)

func TestStoreWithLSMEnginePersistenceAndDedupRecovery(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	eng, err := storage.OpenLSM(storage.LSMOptions{
		Dir:               dir,
		MemtableBytes:     512,
		CompactionTrigger: 2,
		SyncWAL:           true,
	})
	require.NoError(t, err)

	store, err := NewStoreWithEngine(eng)
	require.NoError(t, err)
	store.SetMembership([]snapshot.Member{
		{ID: "n1", RaftAddr: "127.0.0.1:7001", Role: snapshot.MemberVoter},
	})

	ts := int64(1_000_000_000)
	res, err := store.ApplyAt(1, 1, Command{
		Type:              CmdPut,
		ClientID:          "client-a",
		Seq:               1,
		Key:               "k1",
		Value:             []byte("v1"),
		TimestampUnixNano: ts,
	})
	require.NoError(t, err)
	require.Equal(t, ErrCodeOK, res.ErrCode)

	res, err = store.ApplyAt(2, 1, Command{
		Type:              CmdCAS,
		ClientID:          "client-a",
		Seq:               2,
		Key:               "k1",
		ExpectedPresent:   true,
		ExpectedValue:     []byte("v1"),
		Value:             []byte("v2"),
		TimestampUnixNano: ts + int64(10*time.Second),
	})
	require.NoError(t, err)
	require.True(t, res.CASMatched)

	for i := range 25 {
		_, err = store.ApplyAt(uint64(3+i), 1, Command{
			Type:              CmdPut,
			Key:               fmt.Sprintf("item-%02d", i),
			Value:             []byte("payload-data"),
			TimestampUnixNano: ts + int64(20*time.Second),
		})
		require.NoError(t, err)
	}

	snapBytes, err := store.Snapshot()
	require.NoError(t, err)
	require.NoError(t, store.Close())

	// Reopen LSMEngine + Store and confirm state, dedup cache, membership, and applied index recover.
	eng2, err := storage.OpenLSM(storage.LSMOptions{
		Dir:               dir,
		MemtableBytes:     512,
		CompactionTrigger: 2,
		SyncWAL:           true,
	})
	require.NoError(t, err)
	store2, err := NewStoreWithEngine(eng2)
	require.NoError(t, err)
	defer func() { require.NoError(t, store2.Close()) }()

	idx, term := store2.PersistedApplied()
	require.Equal(t, uint64(27), idx)
	require.Equal(t, uint64(1), term)
	require.Len(t, store2.Membership(), 1)

	v, ok := store2.Get("k1")
	require.True(t, ok)
	require.Equal(t, []byte("v2"), v)

	// Replaying client-a seq=2 must deduplicate cleanly without mutating k1.
	dupRes, err := store2.ApplyAt(28, 2, Command{
		Type:              CmdPut,
		ClientID:          "client-a",
		Seq:               2,
		Key:               "k1",
		Value:             []byte("should-not-apply"),
		TimestampUnixNano: ts + int64(30*time.Second),
	})
	require.NoError(t, err)
	require.True(t, dupRes.Deduplicated)
	require.True(t, dupRes.CASMatched)
	vAfter, ok := store2.Get("k1")
	require.True(t, ok)
	require.Equal(t, []byte("v2"), vAfter)

	// Verify snapshot round-trip into a fresh Store.
	store3 := NewStore()
	require.NoError(t, store3.RestoreAt(27, 1, snapBytes))
	require.Equal(t, "v2", func() string { b, _ := store3.Get("k1"); return string(b) }())
	require.Equal(t, 26, store3.Len())
}
