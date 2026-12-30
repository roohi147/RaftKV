package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

const (
	// recordHeaderSize is 4B length + 4B crc32c + 1B type.
	recordHeaderSize = 9

	// MaxRecordPayloadSize bounds single-record allocations against corrupt headers.
	MaxRecordPayloadSize = 64 * 1024 * 1024 // 64 MiB
)

var (
	// ErrCorruptWAL indicates unrecoverable corruption in the WAL.
	ErrCorruptWAL = errors.New("wal: corrupt record")

	// ErrTornTail indicates an incomplete or corrupted record at the tail of the last segment.
	ErrTornTail = errors.New("wal: torn tail record")

	// castagnoliTable is an immutable package-level lookup table (standard CRC32C).
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
)

// RecordType identifies the kind of record stored in a WAL frame.
type RecordType uint8

const (
	// RecordEntry stores a replicated Raft log entry.
	RecordEntry RecordType = 1
	// RecordHardState stores persistent Raft term, commitIndex, and votedFor.
	RecordHardState RecordType = 2
	// RecordSnapshotMarker records the latest compacted snapshot boundary.
	RecordSnapshotMarker RecordType = 3
)

// EntryKind distinguishes normal state-machine commands from Raft control entries.
type EntryKind uint8

const (
	// EntryNormal represents a client KV command.
	EntryNormal EntryKind = 0
	// EntryNoOp represents a leader's initial no-op entry (Raft §5.4.2 / Fig. 8).
	EntryNoOp EntryKind = 1
	// EntryConfigChange represents a single-server cluster membership change.
	EntryConfigChange EntryKind = 2
)

// Entry is a single Raft log entry stored in the WAL.
type Entry struct {
	Index             uint64
	Term              uint64
	Kind              EntryKind
	TimestampUnixNano int64
	Data              []byte
}

// HardState stores Raft persistent metadata (currentTerm, votedFor) plus
// last observed commitIndex for fast readiness recovery.
type HardState struct {
	Term        uint64
	CommitIndex uint64
	VotedFor    string
}

// SnapshotMarker records that a snapshot covering Index/Term has been persisted.
type SnapshotMarker struct {
	Index uint64
	Term  uint64
}

// Record is a decoded WAL frame.
type Record struct {
	Type    RecordType
	Payload []byte
}

func isValidRecordType(t RecordType) bool {
	return t == RecordEntry || t == RecordHardState || t == RecordSnapshotMarker
}

func computeCRC32C(recType RecordType, payload []byte) uint32 {
	h := crc32.New(castagnoliTable)
	_, _ = h.Write([]byte{byte(recType)})
	_, _ = h.Write(payload)
	return h.Sum32()
}

// EncodeRecord serializes a record into the WAL binary frame:
// [length uint32 LE][crc32c uint32 LE][type uint8][payload bytes].
func EncodeRecord(recType RecordType, payload []byte) ([]byte, error) {
	if !isValidRecordType(recType) {
		return nil, fmt.Errorf("%w: invalid record type %d", ErrCorruptWAL, recType)
	}
	if len(payload) > MaxRecordPayloadSize {
		return nil, fmt.Errorf("%w: payload size %d exceeds max %d", ErrCorruptWAL, len(payload), MaxRecordPayloadSize)
	}

	buf := make([]byte, recordHeaderSize+len(payload))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(payload))) //nolint:gosec // bounded by MaxRecordPayloadSize (64 MiB)
	buf[8] = byte(recType)
	copy(buf[recordHeaderSize:], payload)
	binary.LittleEndian.PutUint32(buf[4:8], crc32.Checksum(buf[8:], castagnoliTable))
	return buf, nil
}

// EncodeEntryRecord serializes a WAL Entry record directly into a single framed
// byte slice, avoiding intermediate payload copies on large values.
func EncodeEntryRecord(e Entry) ([]byte, error) {
	if len(e.Data) > MaxRecordPayloadSize-29 {
		return nil, fmt.Errorf("%w: entry data too large (%d bytes)", ErrCorruptWAL, len(e.Data))
	}
	payloadLen := 29 + len(e.Data)
	buf := make([]byte, recordHeaderSize+payloadLen)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(payloadLen)) //nolint:gosec // bounded above
	buf[8] = byte(RecordEntry)
	p := buf[recordHeaderSize:]
	binary.LittleEndian.PutUint64(p[0:8], e.Index)
	binary.LittleEndian.PutUint64(p[8:16], e.Term)
	p[16] = byte(e.Kind)
	binary.LittleEndian.PutUint64(p[17:25], uint64(e.TimestampUnixNano)) //nolint:gosec // preserving signed int64 bit pattern
	binary.LittleEndian.PutUint32(p[25:29], uint32(len(e.Data)))         //nolint:gosec // bounded above
	copy(p[29:], e.Data)
	binary.LittleEndian.PutUint32(buf[4:8], crc32.Checksum(buf[8:], castagnoliTable))
	return buf, nil
}

// DecodeRecord reads and validates a single WAL record from r.
// Returns io.EOF when r is cleanly positioned at end-of-stream before any header byte.
// Returns ErrTornTail on truncated records (including partial headers), or ErrCorruptWAL
// on invalid type, oversized length, or CRC mismatch.
func DecodeRecord(r io.Reader) (Record, int64, error) {
	var hdr [recordHeaderSize]byte
	n, err := io.ReadFull(r, hdr[:])
	if err != nil {
		if errors.Is(err, io.EOF) && n == 0 {
			return Record{}, 0, io.EOF
		}
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return Record{}, int64(n), fmt.Errorf("%w: partial header (%d bytes)", ErrTornTail, n)
		}
		return Record{}, int64(n), err
	}

	payloadLen := binary.LittleEndian.Uint32(hdr[0:4])
	expectedCRC := binary.LittleEndian.Uint32(hdr[4:8])
	recType := RecordType(hdr[8])

	if payloadLen > MaxRecordPayloadSize {
		return Record{}, int64(n), fmt.Errorf("%w: payload length %d exceeds limit %d", ErrCorruptWAL, payloadLen, MaxRecordPayloadSize)
	}
	if !isValidRecordType(recType) {
		return Record{}, int64(n), fmt.Errorf("%w: unknown record type %d", ErrCorruptWAL, recType)
	}

	payload := make([]byte, payloadLen)
	pn, perr := io.ReadFull(r, payload)
	totalRead := int64(n) + int64(pn)
	if perr != nil {
		if errors.Is(perr, io.EOF) || errors.Is(perr, io.ErrUnexpectedEOF) {
			return Record{}, totalRead, fmt.Errorf("%w: partial payload (%d of %d bytes)", ErrTornTail, pn, payloadLen)
		}
		return Record{}, totalRead, perr
	}

	actualCRC := computeCRC32C(recType, payload)
	if actualCRC != expectedCRC {
		return Record{}, totalRead, fmt.Errorf("%w: crc32c mismatch (got 0x%08x, want 0x%08x)", ErrCorruptWAL, actualCRC, expectedCRC)
	}

	return Record{Type: recType, Payload: payload}, totalRead, nil
}

// MarshalEntry encodes an Entry into its WAL payload bytes.
func MarshalEntry(e Entry) ([]byte, error) {
	if len(e.Data) > MaxRecordPayloadSize-29 {
		return nil, fmt.Errorf("%w: entry data too large (%d bytes)", ErrCorruptWAL, len(e.Data))
	}
	buf := make([]byte, 29+len(e.Data))
	binary.LittleEndian.PutUint64(buf[0:8], e.Index)
	binary.LittleEndian.PutUint64(buf[8:16], e.Term)
	buf[16] = byte(e.Kind)
	binary.LittleEndian.PutUint64(buf[17:25], uint64(e.TimestampUnixNano)) //nolint:gosec // preserving signed int64 bit pattern
	binary.LittleEndian.PutUint32(buf[25:29], uint32(len(e.Data)))         //nolint:gosec // bounded above
	copy(buf[29:], e.Data)
	return buf, nil
}

// UnmarshalEntry decodes an Entry from WAL payload bytes.
func UnmarshalEntry(data []byte) (Entry, error) {
	if len(data) < 29 {
		return Entry{}, fmt.Errorf("%w: entry payload too short (%d bytes)", ErrCorruptWAL, len(data))
	}
	dlen := binary.LittleEndian.Uint32(data[25:29])
	if len(data) != 29+int(dlen) {
		return Entry{}, fmt.Errorf("%w: entry data length mismatch (payload %d, declared %d)", ErrCorruptWAL, len(data), 29+int(dlen))
	}
	kind := EntryKind(data[16])
	if kind > EntryConfigChange {
		return Entry{}, fmt.Errorf("%w: invalid entry kind %d", ErrCorruptWAL, kind)
	}
	payload := make([]byte, dlen)
	copy(payload, data[29:])
	return Entry{
		Index:             binary.LittleEndian.Uint64(data[0:8]),
		Term:              binary.LittleEndian.Uint64(data[8:16]),
		Kind:              kind,
		TimestampUnixNano: int64(binary.LittleEndian.Uint64(data[17:25])), //nolint:gosec // restoring signed int64 bit pattern
		Data:              payload,
	}, nil
}

// MarshalHardState encodes HardState into its WAL payload bytes.
func MarshalHardState(hs HardState) ([]byte, error) {
	vbytes := []byte(hs.VotedFor)
	if len(vbytes) > MaxRecordPayloadSize-20 {
		return nil, fmt.Errorf("%w: votedFor too large (%d bytes)", ErrCorruptWAL, len(vbytes))
	}
	buf := make([]byte, 20+len(vbytes))
	binary.LittleEndian.PutUint64(buf[0:8], hs.Term)
	binary.LittleEndian.PutUint64(buf[8:16], hs.CommitIndex)
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(vbytes))) //nolint:gosec // bounded above
	copy(buf[20:], vbytes)
	return buf, nil
}

// UnmarshalHardState decodes HardState from WAL payload bytes.
func UnmarshalHardState(data []byte) (HardState, error) {
	if len(data) < 20 {
		return HardState{}, fmt.Errorf("%w: hardstate payload too short (%d bytes)", ErrCorruptWAL, len(data))
	}
	vlen := binary.LittleEndian.Uint32(data[16:20])
	if len(data) != 20+int(vlen) {
		return HardState{}, fmt.Errorf("%w: hardstate length mismatch", ErrCorruptWAL)
	}
	return HardState{
		Term:        binary.LittleEndian.Uint64(data[0:8]),
		CommitIndex: binary.LittleEndian.Uint64(data[8:16]),
		VotedFor:    string(data[20:]),
	}, nil
}

// MarshalSnapshotMarker encodes SnapshotMarker into its WAL payload bytes.
func MarshalSnapshotMarker(sm SnapshotMarker) []byte {
	buf := make([]byte, 16)
	binary.LittleEndian.PutUint64(buf[0:8], sm.Index)
	binary.LittleEndian.PutUint64(buf[8:16], sm.Term)
	return buf
}

// UnmarshalSnapshotMarker decodes SnapshotMarker from WAL payload bytes.
func UnmarshalSnapshotMarker(data []byte) (SnapshotMarker, error) {
	if len(data) != 16 {
		return SnapshotMarker{}, fmt.Errorf("%w: snapshot marker length %d != 16", ErrCorruptWAL, len(data))
	}
	return SnapshotMarker{
		Index: binary.LittleEndian.Uint64(data[0:8]),
		Term:  binary.LittleEndian.Uint64(data[8:16]),
	}, nil
}
