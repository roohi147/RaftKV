package kv

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/roohi147/raftkv/internal/snapshot"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestStorePutGetDeleteCAS(t *testing.T) {
	t.Parallel()

	s := NewStore()
	ts := int64(1_000_000)

	// Put and Get (verify returned slice is cloned).
	res := s.Apply(Command{Type: CmdPut, Key: "alpha", Value: []byte("v1"), TimestampUnixNano: ts})
	require.Equal(t, ErrCodeOK, res.ErrCode)
	require.Equal(t, 1, s.Len())

	got, ok := s.Get("alpha")
	require.True(t, ok)
	require.Equal(t, []byte("v1"), got)
	got[0] = 'X'
	got2, ok := s.Get("alpha")
	require.True(t, ok)
	require.Equal(t, []byte("v1"), got2)

	// CAS success.
	res = s.Apply(Command{
		Type:              CmdCAS,
		Key:               "alpha",
		ExpectedValue:     []byte("v1"),
		ExpectedPresent:   true,
		Value:             []byte("v2"),
		TimestampUnixNano: ts + 10,
	})
	require.True(t, res.CASMatched)

	// CAS mismatch returns current value.
	res = s.Apply(Command{
		Type:              CmdCAS,
		Key:               "alpha",
		ExpectedValue:     []byte("wrong"),
		ExpectedPresent:   true,
		Value:             []byte("v3"),
		TimestampUnixNano: ts + 20,
	})
	require.False(t, res.CASMatched)
	require.True(t, res.KeyExists)
	require.Equal(t, []byte("v2"), res.CurrentValue)

	// Insert-if-absent CAS.
	res = s.Apply(Command{
		Type:              CmdCAS,
		Key:               "beta",
		ExpectedPresent:   false,
		Value:             []byte("created"),
		TimestampUnixNano: ts + 30,
	})
	require.True(t, res.CASMatched)

	// Delete existing and missing key.
	res = s.Apply(Command{Type: CmdDelete, Key: "alpha", TimestampUnixNano: ts + 40})
	require.True(t, res.Deleted)
	res = s.Apply(Command{Type: CmdDelete, Key: "alpha", TimestampUnixNano: ts + 50})
	require.False(t, res.Deleted)

	// Empty key rejected.
	res = s.Apply(Command{Type: CmdPut, Key: "", Value: []byte("bad")})
	require.Equal(t, ErrCodeInvalidArg, res.ErrCode)

	// NoOp and ConfigChange succeed without mutating KV data.
	res = s.Apply(Command{Type: CmdNoOp, TimestampUnixNano: ts + 60})
	require.Equal(t, ErrCodeOK, res.ErrCode)
	res = s.Apply(Command{Type: CmdConfigChange, TimestampUnixNano: ts + 70})
	require.Equal(t, ErrCodeOK, res.ErrCode)
}

func TestStoreExactlyOnceDedupAndDeterministicExpiry(t *testing.T) {
	t.Parallel()

	s := NewStore()
	base := int64(10_000_000_000)

	// First CAS succeeds: alpha 0 -> 1.
	r1 := s.Apply(Command{
		Type:              CmdPut,
		ClientID:          "c1",
		Seq:               1,
		Key:               "k",
		Value:             []byte("v1"),
		TimestampUnixNano: base,
	})
	require.Equal(t, ErrCodeOK, r1.ErrCode)
	require.False(t, r1.Deduplicated)

	// Another client overwrites k -> v2.
	s.Apply(Command{
		Type:              CmdPut,
		ClientID:          "c2",
		Seq:               1,
		Key:               "k",
		Value:             []byte("v2"),
		TimestampUnixNano: base + 100,
	})

	// Duplicate retry of c1 seq=1 MUST NOT overwrite v2 back to v1.
	r1Dup := s.Apply(Command{
		Type:              CmdPut,
		ClientID:          "c1",
		Seq:               1,
		Key:               "k",
		Value:             []byte("v1"),
		TimestampUnixNano: base + 200,
	})
	require.True(t, r1Dup.Deduplicated)
	val, ok := s.Get("k")
	require.True(t, ok)
	require.Equal(t, []byte("v2"), val)

	// Failed CAS (mismatch) is also cached in dedup table.
	rCAS := s.Apply(Command{
		Type:              CmdCAS,
		ClientID:          "c1",
		Seq:               2,
		Key:               "k",
		ExpectedValue:     []byte("stale"),
		ExpectedPresent:   true,
		Value:             []byte("v3"),
		TimestampUnixNano: base + 300,
	})
	require.False(t, rCAS.CASMatched)
	require.Equal(t, []byte("v2"), rCAS.CurrentValue)

	// Even if c2 changes k to "stale", retrying c1 seq=2 returns cached mismatch!
	s.Apply(Command{
		Type:              CmdPut,
		ClientID:          "c2",
		Seq:               2,
		Key:               "k",
		Value:             []byte("stale"),
		TimestampUnixNano: base + 400,
	})
	rCASDup := s.Apply(Command{
		Type:              CmdCAS,
		ClientID:          "c1",
		Seq:               2,
		Key:               "k",
		ExpectedValue:     []byte("stale"),
		ExpectedPresent:   true,
		Value:             []byte("v3"),
		TimestampUnixNano: base + 500,
	})
	require.True(t, rCASDup.Deduplicated)
	require.False(t, rCASDup.CASMatched)
	require.Equal(t, []byte("v2"), rCASDup.CurrentValue)

	// Stale seq < LastSeq returns ErrCodeStaleSeq.
	rStale := s.Apply(Command{
		Type:              CmdPut,
		ClientID:          "c1",
		Seq:               1,
		Key:               "k",
		Value:             []byte("old"),
		TimestampUnixNano: base + 600,
	})
	require.Equal(t, ErrCodeStaleSeq, rStale.ErrCode)

	// Advance replicated timestamp > 1 hour -> c1 and c2 expire deterministically.
	afterTTL := base + int64(SessionTTL) + int64(time.Minute)
	s.Apply(Command{Type: CmdNoOp, TimestampUnixNano: afterTTL})
	require.Equal(t, 0, s.DedupLen())
}

func TestStoreSnapshotRestoreAndCommandCodec(t *testing.T) {
	t.Parallel()

	s1 := NewStore()
	s1.SetMembership([]snapshot.Member{
		{ID: "n2", RaftAddr: ":7002", Role: snapshot.MemberVoter},
		{ID: "n1", RaftAddr: ":7001", Role: snapshot.MemberVoter},
	})
	require.Len(t, s1.Membership(), 2)
	s1.Apply(Command{Type: CmdPut, ClientID: "c1", Seq: 1, Key: "a", Value: []byte("1"), TimestampUnixNano: 100})
	s1.Apply(Command{Type: CmdPut, ClientID: "c2", Seq: 3, Key: "b", Value: []byte("2"), TimestampUnixNano: 200})

	snapBytes, err := s1.Snapshot()
	require.NoError(t, err)

	s2 := NewStore()
	require.NoError(t, s2.Restore(snapBytes))
	snapBytes2, err := s2.Snapshot()
	require.NoError(t, err)
	require.Equal(t, snapBytes, snapBytes2)

	// Verify restored dedup prevents replay of c1 seq=1.
	dup := s2.Apply(Command{Type: CmdPut, ClientID: "c1", Seq: 1, Key: "a", Value: []byte("overwrite"), TimestampUnixNano: 250})
	require.True(t, dup.Deduplicated)
	v, ok := s2.Get("a")
	require.True(t, ok)
	require.Equal(t, []byte("1"), v)

	// Invalid snapshot bytes fail cleanly.
	require.ErrorIs(t, s2.Restore([]byte("bad")), ErrCorruptState)

	// Command encode/decode round-trip.
	cmd := Command{
		Type:              CmdCAS,
		ClientID:          "client-uuid",
		Seq:               9,
		TimestampUnixNano: 999999,
		Key:               "key",
		Value:             []byte("new"),
		ExpectedValue:     []byte("old"),
		ExpectedPresent:   true,
	}
	enc, err := EncodeCommand(cmd)
	require.NoError(t, err)
	dec, err := DecodeCommand(enc)
	require.NoError(t, err)
	require.Equal(t, cmd, dec)

	_, err = EncodeCommand(Command{Type: CommandType(99)})
	require.ErrorIs(t, err, ErrInvalidCommand)
	_, err = DecodeCommand([]byte{99})
	require.ErrorIs(t, err, ErrInvalidCommand)
}

func TestDedupHeapIncrementalExpiryAndRestore(t *testing.T) {
	t.Parallel()

	s := NewStore()
	base := int64(1_000_000_000_000)

	// Populate 500 sessions at staggered timestamps; refresh oldest before expiry.
	for i := range 500 {
		cid := fmt.Sprintf("client-%04d", i)
		res := s.Apply(Command{
			Type:              CmdPut,
			ClientID:          cid,
			Seq:               1,
			Key:               "k",
			Value:             []byte("v"),
			TimestampUnixNano: base + int64(i)*int64(time.Second),
		})
		require.Equal(t, ErrCodeOK, res.ErrCode)
	}
	require.Equal(t, 500, s.DedupLen())

	// Update client-0000 so it is no longer the oldest in the min-heap.
	s.Apply(Command{
		Type:              CmdPut,
		ClientID:          "client-0000",
		Seq:               2,
		Key:               "k",
		Value:             []byte("v2"),
		TimestampUnixNano: base + 1000*int64(time.Second),
	})

	// Advance clock so only client-0001..client-0009 are older than SessionTTL.
	cutoff := base + int64(SessionTTL) + 10*int64(time.Second)
	s.Apply(Command{Type: CmdNoOp, TimestampUnixNano: cutoff})
	require.Equal(t, 491, s.DedupLen())

	// client-0000 must still deduplicate seq=2 while client-0001 was evicted.
	dup0 := s.Apply(Command{
		Type:              CmdPut,
		ClientID:          "client-0000",
		Seq:               2,
		Key:               "k",
		Value:             []byte("overwrite"),
		TimestampUnixNano: cutoff + 1,
	})
	require.True(t, dup0.Deduplicated)

	// Snapshot/restore preserves heap ordering for subsequent expirations.
	snapBytes, err := s.Snapshot()
	require.NoError(t, err)
	s2 := NewStore()
	require.NoError(t, s2.Restore(snapBytes))
	s2.Apply(Command{Type: CmdNoOp, TimestampUnixNano: cutoff + int64(SessionTTL) + int64(time.Minute)})
	require.Equal(t, 0, s2.DedupLen())
}

func BenchmarkApplyManyActiveClients(b *testing.B) {
	s := NewStore()
	base := int64(1_000_000_000_000)
	for i := range 5000 {
		s.Apply(Command{
			Type:              CmdPut,
			ClientID:          fmt.Sprintf("warm-%05d", i),
			Seq:               1,
			Key:               "k",
			Value:             []byte("v"),
			TimestampUnixNano: base + int64(i),
		})
	}
	b.ResetTimer()
	for i := range b.N {
		s.Apply(Command{
			Type:              CmdPut,
			ClientID:          fmt.Sprintf("bench-%03d", i%100),
			Seq:               uint64(i/100 + 2), //nolint:gosec // benchmark loop index >= 0
			Key:               "hot",
			Value:             []byte("val"),
			TimestampUnixNano: base + 10_000 + int64(i),
		})
	}
}
