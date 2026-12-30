package storage

import (
	"errors"
	"strings"
)

const (
	// DefaultBloomFPRate is the default Bloom filter false-positive probability.
	DefaultBloomFPRate = 0.01

	// DefaultLSMMemtableBytes is the default active memtable size before rotation (4 MiB).
	DefaultLSMMemtableBytes int64 = 4 * 1024 * 1024

	// DefaultLSMCompactionTrigger is the default L0 SSTable count that triggers compaction.
	DefaultLSMCompactionTrigger = 4

	// DefaultLSMSSTableTargetBytes is the target output SSTable size at L1+ (8 MiB).
	DefaultLSMSSTableTargetBytes int64 = 8 * 1024 * 1024

	// DefaultLSMMaxImmutableMemtables limits queued unflushed memtables before write backpressure.
	DefaultLSMMaxImmutableMemtables = 4
)

var (
	// ErrClosed indicates operations attempted on a closed storage engine or snapshot.
	ErrClosed = errors.New("storage: closed")

	// ErrInvalidKey indicates an empty or disallowed key argument.
	ErrInvalidKey = errors.New("storage: invalid key")

	// ErrCorruptWAL indicates unrecoverable corruption inside the LSM WAL.
	ErrCorruptWAL = errors.New("storage: corrupt lsm wal")

	// ErrCorruptSSTable indicates a checksum, magic, or structural error in an SSTable.
	ErrCorruptSSTable = errors.New("storage: corrupt sstable")

	// ErrCorruptManifest indicates a corrupt or missing LSM MANIFEST.
	ErrCorruptManifest = errors.New("storage: corrupt manifest")
)

// KVPair represents a deterministic key-value entry returned by scans or iterators.
type KVPair struct {
	Key   string
	Value []byte
}

// WriteOp describes a single key mutation executed atomically inside ApplyBatch.
type WriteOp struct {
	System bool
	Key    string
	Value  []byte
	Delete bool
}

// ScanOptions configures ordered key range and prefix queries.
type ScanOptions struct {
	Start    string
	End      string
	Prefix   string
	Cursor   string
	Limit    int
	MaxBytes int
	Reverse  bool
}

// ScanResult holds a bounded deterministic page of KV pairs and pagination metadata.
type ScanResult struct {
	Items      []KVPair
	NextCursor string
	HasMore    bool
}

// EngineStats summarizes storage engine capacity, compaction, and filter telemetry.
type EngineStats struct {
	Engine             string
	KeysApprox         uint64
	MemtableBytes      int64
	ImmutableMemtables int
	SSTableCount       int
	Level0Tables       int
	Level1Tables       int
	DiskBytes          int64
	WALBytes           int64
	Compactions        uint64
	CompactionBytesIn  uint64
	CompactionBytesOut uint64
	CompactionNanos    int64
	BloomLookups       uint64
	BloomNegatives     uint64
	BloomFalsePos      uint64
}

// Iterator traverses sorted key-value entries until Next returns false.
// Callers must invoke Close when finished.
type Iterator interface {
	Next() bool
	Key() string
	Value() []byte
	Err() error
	Close() error
}

// StorageSnapshot represents a consistent, immutable point-in-time view of the
// engine state. Backing resources remain pinned until Release is called.
type StorageSnapshot interface { //nolint:revive // matches RaftKV 2.0 spec type name StorageSnapshot
	Get(key string) ([]byte, bool, error)
	GetSystem(key string) ([]byte, bool, error)
	Scan(start, end string, limit int) ([]KVPair, error)
	NewIterator(start, end string, reverse bool) (Iterator, error)
	NewSystemIterator(prefix string) (Iterator, error)
	Release() error
}

// Engine decouples the Raft state machine from its concrete storage backend.
type Engine interface {
	Put(key string, value []byte) error
	Get(key string) ([]byte, bool, error)
	Delete(key string) error
	Scan(start, end string, limit int) ([]KVPair, error)
	ScanOpts(opts ScanOptions) (ScanResult, error)
	ApplyBatch(ops []WriteOp) error
	GetSystem(key string) ([]byte, bool, error)
	ScanSystem(prefix string) ([]KVPair, error)
	ReplaceAll(userEntries, systemEntries []KVPair) error
	Snapshot() (StorageSnapshot, error)
	Compact() error
	Stats() EngineStats
	Close() error
}

// PrefixEnd returns the smallest lexicographical exclusive upper bound greater
// than every string starting with prefix, or "" if prefix is empty or all 0xff.
func PrefixEnd(prefix string) string {
	if prefix == "" {
		return ""
	}
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1])
		}
	}
	return ""
}

// NormalizeScanRange resolves Prefix and Cursor into effective [start, end) bounds.
func NormalizeScanRange(opts ScanOptions) (start, end string, valid bool) {
	start = opts.Start
	end = opts.End
	if opts.Prefix != "" {
		if start == "" || strings.Compare(start, opts.Prefix) < 0 {
			start = opts.Prefix
		}
		pEnd := PrefixEnd(opts.Prefix)
		if pEnd != "" && (end == "" || strings.Compare(pEnd, end) < 0) {
			end = pEnd
		}
	}
	if opts.Cursor != "" {
		if !opts.Reverse {
			// Cursor is the last key previously returned; advance past it.
			afterCursor := opts.Cursor + "\x00"
			if strings.Compare(afterCursor, start) > 0 {
				start = afterCursor
			}
		} else if end == "" || strings.Compare(opts.Cursor, end) < 0 {
			// In reverse mode, End is exclusive so Cursor directly caps < Cursor.
			end = opts.Cursor
		}
	}
	if end != "" && strings.Compare(start, end) >= 0 {
		return start, end, false
	}
	return start, end, true
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}
