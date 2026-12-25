package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestRecordRoundTripAndErrors(t *testing.T) {
	t.Parallel()

	entry := Entry{
		Index:             42,
		Term:              7,
		Kind:              EntryNormal,
		TimestampUnixNano: 1700000000123456789,
		Data:              []byte("put:k=v"),
	}
	ep, err := MarshalEntry(entry)
	require.NoError(t, err)
	frame, err := EncodeRecord(RecordEntry, ep)
	require.NoError(t, err)

	rec, n, err := DecodeRecord(bytes.NewReader(frame))
	require.NoError(t, err)
	require.Equal(t, int64(len(frame)), n)
	require.Equal(t, RecordEntry, rec.Type)

	gotEntry, err := UnmarshalEntry(rec.Payload)
	require.NoError(t, err)
	require.Equal(t, entry, gotEntry)

	hs := HardState{Term: 9, CommitIndex: 33, VotedFor: "n2"}
	hsp, err := MarshalHardState(hs)
	require.NoError(t, err)
	hsFrame, err := EncodeRecord(RecordHardState, hsp)
	require.NoError(t, err)

	rec, _, err = DecodeRecord(bytes.NewReader(hsFrame))
	require.NoError(t, err)
	gotHS, err := UnmarshalHardState(rec.Payload)
	require.NoError(t, err)
	require.Equal(t, hs, gotHS)

	sm := SnapshotMarker{Index: 100, Term: 5}
	smFrame, err := EncodeRecord(RecordSnapshotMarker, MarshalSnapshotMarker(sm))
	require.NoError(t, err)

	rec, _, err = DecodeRecord(bytes.NewReader(smFrame))
	require.NoError(t, err)
	gotSM, err := UnmarshalSnapshotMarker(rec.Payload)
	require.NoError(t, err)
	require.Equal(t, sm, gotSM)

	// Clean EOF.
	_, _, err = DecodeRecord(bytes.NewReader(nil))
	require.ErrorIs(t, err, io.EOF)

	// Invalid type on encode.
	_, err = EncodeRecord(RecordType(99), []byte("x"))
	require.ErrorIs(t, err, ErrCorruptWAL)

	// Partial header -> ErrTornTail.
	_, _, err = DecodeRecord(bytes.NewReader(frame[:4]))
	require.ErrorIs(t, err, ErrTornTail)

	// Partial payload -> ErrTornTail.
	_, _, err = DecodeRecord(bytes.NewReader(frame[:len(frame)-2]))
	require.ErrorIs(t, err, ErrTornTail)

	// CRC mismatch -> ErrCorruptWAL.
	corrupt := append([]byte(nil), frame...)
	corrupt[len(corrupt)-1] ^= 0xFF
	_, _, err = DecodeRecord(bytes.NewReader(corrupt))
	require.ErrorIs(t, err, ErrCorruptWAL)

	// Oversized length -> ErrCorruptWAL.
	oversized := make([]byte, recordHeaderSize)
	binary.LittleEndian.PutUint32(oversized[0:4], MaxRecordPayloadSize+1)
	oversized[8] = byte(RecordEntry)
	_, _, err = DecodeRecord(bytes.NewReader(oversized))
	require.ErrorIs(t, err, ErrCorruptWAL)

	// Unknown record type in header -> ErrCorruptWAL.
	badType := append([]byte(nil), frame...)
	badType[8] = 99
	_, _, err = DecodeRecord(bytes.NewReader(badType))
	require.ErrorIs(t, err, ErrCorruptWAL)

	// Unmarshal validation errors.
	_, err = UnmarshalEntry([]byte{1, 2})
	require.ErrorIs(t, err, ErrCorruptWAL)
	_, err = UnmarshalHardState([]byte{1, 2})
	require.ErrorIs(t, err, ErrCorruptWAL)
	_, err = UnmarshalSnapshotMarker([]byte{1, 2})
	require.ErrorIs(t, err, ErrCorruptWAL)
}

func TestWALReplayRotationAndCompact(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	w, state, err := Open(Options{
		Dir:         dir,
		SegmentSize: 180,
		SyncPolicy:  SyncAlways,
	})
	require.NoError(t, err)
	require.Empty(t, state.Entries)

	require.NoError(t, w.SaveHardState(HardState{Term: 2, CommitIndex: 0, VotedFor: "n1"}))
	require.NoError(t, w.SaveSnapshotMarker(SnapshotMarker{Index: 0, Term: 0}))

	var want []Entry
	for i := uint64(1); i <= 15; i++ {
		e := Entry{
			Index:             i,
			Term:              2,
			Kind:              EntryNormal,
			TimestampUnixNano: int64(i * 1000),
			Data:              []byte("payload-data-for-rotation-test"),
		}
		want = append(want, e)
		require.NoError(t, w.AppendEntries([]Entry{e}))
	}

	require.NoError(t, w.SaveHardState(HardState{Term: 3, CommitIndex: 12, VotedFor: "n2"}))
	segsBeforeCompact := w.SegmentFiles()
	require.Greater(t, len(segsBeforeCompact), 2)
	require.Equal(t, "wal-0000000000000001.log", segsBeforeCompact[0])
	require.NoError(t, w.Close())

	// Reopen and verify all records.
	w2, state2, err := Open(Options{Dir: dir, SegmentSize: 180, SyncPolicy: SyncAlways})
	require.NoError(t, err)
	require.Equal(t, want, state2.Entries)
	require.True(t, state2.HasHardState)
	require.Equal(t, HardState{Term: 3, CommitIndex: 12, VotedFor: "n2"}, state2.HardState)
	require.True(t, state2.HasSnapshotMarker)

	// Compact up to index 10; should delete earlier closed segments but keep active tail.
	require.NoError(t, w2.Compact(10))
	segsAfterCompact := w2.SegmentFiles()
	require.Less(t, len(segsAfterCompact), len(segsBeforeCompact))
	require.GreaterOrEqual(t, len(segsAfterCompact), 1)
	require.NoError(t, w2.Close())
}

func TestWALTruncateAfterPreservesHardState(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	w, _, err := Open(Options{
		Dir:         dir,
		SegmentSize: 120,
		SyncPolicy:  SyncAlways,
	})
	require.NoError(t, err)

	for i := uint64(1); i <= 6; i++ {
		require.NoError(t, w.AppendEntries([]Entry{{
			Index: i,
			Term:  1,
			Kind:  EntryNormal,
			Data:  []byte("entry-bytes-0123456789"),
		}}))
		if i == 4 {
			require.NoError(t, w.SaveHardState(HardState{Term: 4, CommitIndex: 2, VotedFor: "n3"}))
		}
	}

	// Truncate entries after index 2 (crosses HardState written after entry 4).
	require.NoError(t, w.TruncateAfter(2))
	require.NoError(t, w.AppendEntries([]Entry{{
		Index: 3,
		Term:  4,
		Kind:  EntryNoOp,
	}}))
	require.NoError(t, w.Close())

	w2, state, err := Open(Options{Dir: dir, SegmentSize: 120, SyncPolicy: SyncAlways})
	require.NoError(t, err)
	require.Len(t, state.Entries, 3)
	require.Equal(t, uint64(1), state.Entries[0].Index)
	require.Equal(t, uint64(2), state.Entries[1].Index)
	require.Equal(t, uint64(3), state.Entries[2].Index)
	require.Equal(t, uint64(4), state.Entries[2].Term)
	require.True(t, state.HasHardState)
	require.Equal(t, HardState{Term: 4, CommitIndex: 2, VotedFor: "n3"}, state.HardState)

	// Truncate everything (index 0) and verify HardState still survives.
	require.NoError(t, w2.TruncateAfter(0))
	require.NoError(t, w2.Close())

	w3, state3, err := Open(Options{Dir: dir, SegmentSize: 120, SyncPolicy: SyncAlways})
	require.NoError(t, err)
	require.Empty(t, state3.Entries)
	require.True(t, state3.HasHardState)
	require.Equal(t, "n3", state3.HardState.VotedFor)
	require.NoError(t, w3.Close())
}

func TestWALSyncCloseErrorsAndSnapshotMarkerAfterTruncate(t *testing.T) {
	t.Parallel()

	_, _, err := Open(Options{})
	require.Error(t, err)

	dir := t.TempDir()
	// Place an unrelated file in WAL dir so listSegments skips non-matching entries.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "README.txt"), []byte("ignore"), 0o600))

	w, _, err := Open(Options{Dir: dir, SyncPolicy: SyncAlways})
	require.NoError(t, err)
	require.NoError(t, w.Compact(10)) // single segment no-op
	require.NoError(t, w.SaveSnapshotMarker(SnapshotMarker{Index: 1, Term: 1}))
	require.NoError(t, w.AppendEntries([]Entry{{Index: 1, Term: 1, Data: []byte("a")}}))
	require.NoError(t, w.Sync())

	// TruncateAfter preserves SnapshotMarker too.
	require.NoError(t, w.TruncateAfter(0))
	require.NoError(t, w.Close())
	require.NoError(t, w.Close()) // idempotent close

	require.Error(t, w.AppendEntries([]Entry{{Index: 1, Term: 1}}))
	require.Error(t, w.SaveHardState(HardState{Term: 1}))
	require.Error(t, w.SaveSnapshotMarker(SnapshotMarker{Index: 1, Term: 1}))
	require.Error(t, w.TruncateAfter(0))
	require.Error(t, w.Compact(0))
	require.Error(t, w.Sync())

	w2, state, err := Open(Options{Dir: dir, SyncPolicy: SyncAlways})
	require.NoError(t, err)
	require.True(t, state.HasSnapshotMarker)
	require.Equal(t, SnapshotMarker{Index: 1, Term: 1}, state.SnapshotMarker)
	require.NoError(t, w2.Close())
}

func TestWALTornTailRecovery(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		appendBad func(t *testing.T, path string)
	}{
		{
			name: "partial header at tail",
			appendBad: func(t *testing.T, path string) {
				t.Helper()
				f, err := os.OpenFile(filepath.Clean(path), os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec // path is inside t.TempDir()
				require.NoError(t, err)
				_, err = f.Write([]byte{0x10, 0x00, 0x00})
				require.NoError(t, err)
				require.NoError(t, f.Close())
			},
		},
		{
			name: "partial payload at tail",
			appendBad: func(t *testing.T, path string) {
				t.Helper()
				ep, err := MarshalEntry(Entry{Index: 99, Term: 2, Data: []byte("incomplete-entry-payload")})
				require.NoError(t, err)
				frame, err := EncodeRecord(RecordEntry, ep)
				require.NoError(t, err)
				f, err := os.OpenFile(filepath.Clean(path), os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec // path is inside t.TempDir()
				require.NoError(t, err)
				_, err = f.Write(frame[:len(frame)-5])
				require.NoError(t, err)
				require.NoError(t, f.Close())
			},
		},
		{
			name: "crc mismatch on final record at tail",
			appendBad: func(t *testing.T, path string) {
				t.Helper()
				ep, err := MarshalEntry(Entry{Index: 99, Term: 2, Data: []byte("corrupt-tail-entry")})
				require.NoError(t, err)
				frame, err := EncodeRecord(RecordEntry, ep)
				require.NoError(t, err)
				frame[len(frame)-1] ^= 0xAA
				f, err := os.OpenFile(filepath.Clean(path), os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec // path is inside t.TempDir()
				require.NoError(t, err)
				_, err = f.Write(frame)
				require.NoError(t, err)
				require.NoError(t, f.Close())
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			w, _, err := Open(Options{Dir: dir, SyncPolicy: SyncAlways})
			require.NoError(t, err)
			require.NoError(t, w.AppendEntries([]Entry{
				{Index: 1, Term: 1, Data: []byte("one")},
				{Index: 2, Term: 1, Data: []byte("two")},
			}))
			segFile := filepath.Join(dir, w.SegmentFiles()[0])
			require.NoError(t, w.Close())

			tc.appendBad(t, segFile)

			w2, state, err := Open(Options{Dir: dir, SyncPolicy: SyncAlways})
			require.NoError(t, err)
			require.Equal(t, 1, state.TruncatedTails)
			require.Len(t, state.Entries, 2)

			// Verify appending after tail truncation works cleanly.
			require.NoError(t, w2.AppendEntries([]Entry{{Index: 3, Term: 1, Data: []byte("three")}}))
			require.NoError(t, w2.Close())

			w3, state3, err := Open(Options{Dir: dir, SyncPolicy: SyncAlways})
			require.NoError(t, err)
			require.Equal(t, 0, state3.TruncatedTails)
			require.Len(t, state3.Entries, 3)
			require.NoError(t, w3.Close())
		})
	}
}

func TestWALMidLogCorruptionRefused(t *testing.T) {
	t.Parallel()

	t.Run("mid-segment corruption in last segment", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		w, _, err := Open(Options{Dir: dir, SyncPolicy: SyncAlways})
		require.NoError(t, err)
		for i := uint64(1); i <= 5; i++ {
			require.NoError(t, w.AppendEntries([]Entry{{
				Index: i,
				Term:  1,
				Data:  []byte("record-payload-bytes"),
			}}))
		}
		segPath := filepath.Join(dir, w.SegmentFiles()[0])
		require.NoError(t, w.Close())

		raw, err := os.ReadFile(filepath.Clean(segPath)) //nolint:gosec // segPath is created inside t.TempDir()
		require.NoError(t, err)
		// Flip a byte inside the second record (well before EOF).
		raw[70] ^= 0xFF
		require.NoError(t, os.WriteFile(filepath.Clean(segPath), raw, 0o600)) //nolint:gosec // test fixture in t.TempDir()

		_, _, err = Open(Options{Dir: dir, SyncPolicy: SyncAlways})
		require.Error(t, err)
		require.True(t, errors.Is(err, ErrCorruptWAL), "expected ErrCorruptWAL, got %v", err)
	})

	t.Run("corruption in non-last segment", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		w, _, err := Open(Options{Dir: dir, SegmentSize: 100, SyncPolicy: SyncAlways})
		require.NoError(t, err)
		for i := uint64(1); i <= 6; i++ {
			require.NoError(t, w.AppendEntries([]Entry{{
				Index: i,
				Term:  1,
				Data:  []byte("segment-rotation-payload-bytes"),
			}}))
		}
		segs := w.SegmentFiles()
		require.Greater(t, len(segs), 1)
		firstSeg := filepath.Join(dir, segs[0])
		require.NoError(t, w.Close())

		// Truncate first (non-last) segment to simulate missing tail in a closed segment.
		info, err := os.Stat(firstSeg)
		require.NoError(t, err)
		require.NoError(t, os.Truncate(firstSeg, info.Size()-3))

		_, _, err = Open(Options{Dir: dir, SegmentSize: 100, SyncPolicy: SyncAlways})
		require.Error(t, err)
		require.ErrorIs(t, err, ErrTornTail)
	})
}

func TestWALBatchSyncConcurrent(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	w, _, err := Open(Options{
		Dir:         dir,
		SyncPolicy:  SyncBatch,
		BatchWindow: 2 * time.Millisecond,
	})
	require.NoError(t, err)

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(id int) {
			defer wg.Done()
			aerr := w.AppendEntries([]Entry{{
				Index: uint64(id + 1), //nolint:gosec // id >= 0
				Term:  1,
				Data:  []byte("batch"),
			}})
			require.NoError(t, aerr)
		}(i)
	}
	wg.Wait()
	require.NoError(t, w.Close())

	w2, state, err := Open(Options{Dir: dir, SyncPolicy: SyncAlways})
	require.NoError(t, err)
	require.Len(t, state.Entries, workers)
	require.NoError(t, w2.Close())
}

func FuzzDecodeRecord(f *testing.F) {
	ep, err := MarshalEntry(Entry{Index: 1, Term: 1, Kind: EntryNormal, Data: []byte("hello")})
	if err == nil {
		if frame, err := EncodeRecord(RecordEntry, ep); err == nil {
			f.Add(frame)
		}
	}
	if hsp, err := MarshalHardState(HardState{Term: 2, CommitIndex: 1, VotedFor: "n1"}); err == nil {
		if frame, err := EncodeRecord(RecordHardState, hsp); err == nil {
			f.Add(frame)
		}
	}
	if frame, err := EncodeRecord(RecordSnapshotMarker, MarshalSnapshotMarker(SnapshotMarker{Index: 5, Term: 2})); err == nil {
		f.Add(frame)
	}
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 0})

	f.Fuzz(func(_ *testing.T, data []byte) {
		r := bytes.NewReader(data)
		for {
			rec, _, err := DecodeRecord(r)
			if err != nil {
				return
			}
			switch rec.Type {
			case RecordEntry:
				if _, uerr := UnmarshalEntry(rec.Payload); uerr != nil {
					return
				}
			case RecordHardState:
				if _, uerr := UnmarshalHardState(rec.Payload); uerr != nil {
					return
				}
			case RecordSnapshotMarker:
				if _, uerr := UnmarshalSnapshotMarker(rec.Payload); uerr != nil {
					return
				}
			}
		}
	})
}
