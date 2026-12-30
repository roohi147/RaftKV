package kv

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStoreTxnAtomicCommitRollbackDedupAndSnapshot(t *testing.T) {
	t.Parallel()

	s := NewStore()
	ts := int64(5_000_000_000)

	// Initialize k1=100, k2=100.
	_, err := s.ApplyAt(1, 1, Command{Type: CmdPut, Key: "k1", Value: []byte("100"), TimestampUnixNano: ts})
	require.NoError(t, err)
	_, err = s.ApplyAt(2, 1, Command{Type: CmdPut, Key: "k2", Value: []byte("100"), TimestampUnixNano: ts})
	require.NoError(t, err)

	// Condition fails on k2 ("999" != "100") -> k1, k2, and k3 must remain untouched.
	failCmd := Command{
		Type:              CmdTxn,
		ClientID:          "txn-c1",
		Seq:               1,
		TimestampUnixNano: ts + 100,
		TxnConditions: []TxnCondition{
			{Key: "k1", Target: TxnCompareValue, ExpectedValue: []byte("100")},
			{Key: "k2", Target: TxnCompareValue, ExpectedValue: []byte("999")},
		},
		TxnOps: []TxnOp{
			{Type: TxnOpPut, Key: "k1", Value: []byte("50")},
			{Type: TxnOpPut, Key: "k3", Value: []byte("created")},
		},
	}
	rFail, err := s.ApplyAt(3, 1, failCmd)
	require.NoError(t, err)
	require.Equal(t, ErrCodeOK, rFail.ErrCode)
	require.False(t, rFail.TxnSucceeded)
	require.Equal(t, "k2", rFail.TxnFailedKey)

	v1, _ := s.Get("k1")
	require.Equal(t, []byte("100"), v1)
	_, k3Exists := s.Get("k3")
	require.False(t, k3Exists)

	// Passing transaction: transfer + create k3 + delete temp key atomically.
	okCmd := Command{
		Type:              CmdTxn,
		ClientID:          "txn-c1",
		Seq:               2,
		TimestampUnixNano: ts + 200,
		TxnConditions: []TxnCondition{
			{Key: "k1", Target: TxnCompareValue, ExpectedValue: []byte("100")},
			{Key: "k3", Target: TxnCompareExists, ExpectedExists: false},
		},
		TxnOps: []TxnOp{
			{Type: TxnOpPut, Key: "k1", Value: []byte("70")},
			{Type: TxnOpPut, Key: "k2", Value: []byte("130")},
			{Type: TxnOpPut, Key: "k3", Value: []byte("new")},
			{Type: TxnOpDelete, Key: "missing"},
		},
	}
	rOK, err := s.ApplyAt(4, 1, okCmd)
	require.NoError(t, err)
	require.True(t, rOK.TxnSucceeded)
	require.Equal(t, uint32(4), rOK.TxnAppliedOps)
	require.False(t, rOK.Deduplicated)

	// Snapshot + restore preserves cached Txn dedup outcome.
	snapBytes, err := s.Snapshot()
	require.NoError(t, err)

	s2 := NewStore()
	require.NoError(t, s2.RestoreAt(4, 1, snapBytes))

	dupRes, err := s2.ApplyAt(5, 2, okCmd)
	require.NoError(t, err)
	require.True(t, dupRes.Deduplicated)
	require.True(t, dupRes.TxnSucceeded)
	require.Equal(t, uint32(4), dupRes.TxnAppliedOps)

	v1After, _ := s2.Get("k1")
	v2After, _ := s2.Get("k2")
	v3After, ok3 := s2.Get("k3")
	require.Equal(t, []byte("70"), v1After)
	require.Equal(t, []byte("130"), v2After)
	require.True(t, ok3)
	require.Equal(t, []byte("new"), v3After)

	// Encode/decode protobuf round-trip for CmdTxn.
	raw, err := EncodeCommand(okCmd)
	require.NoError(t, err)
	dec, err := DecodeCommand(raw)
	require.NoError(t, err)
	require.Equal(t, okCmd, dec)
	require.NoError(t, DecodeCommandForFuzz(raw))
}

func FuzzDecodeCommand(f *testing.F) {
	seedCmd := Command{
		Type:              CmdTxn,
		ClientID:          "fuzz-client",
		Seq:               1,
		TimestampUnixNano: 123456789,
		TxnConditions: []TxnCondition{
			{Key: "k1", Target: TxnCompareValue, ExpectedValue: []byte("v1")},
		},
		TxnOps: []TxnOp{
			{Type: TxnOpPut, Key: "k1", Value: []byte("v2")},
			{Type: TxnOpDelete, Key: "k2"},
		},
	}
	if raw, err := EncodeCommand(seedCmd); err == nil {
		f.Add(raw)
	}
	f.Fuzz(func(_ *testing.T, data []byte) {
		if err := DecodeCommandForFuzz(data); err != nil {
			return
		}
	})
}
