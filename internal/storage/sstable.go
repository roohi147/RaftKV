package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
)

const (
	sstableMagic         = "RKVSST01"
	sstableFooterSize    = 56 // magic(8) + indexOff(8) + indexLen(4) + bloomOff(8) + bloomLen(4) + entryCount(8) + maxSeq(8) + flags(4) + crc(4)
	sstableBlockTarget   = 4 * 1024
	sstableMaxBlockBytes = 128 * 1024 * 1024
)

var sstCastagnoli = crc32.MakeTable(crc32.Castagnoli)

type sparseIndexEntry struct {
	lastKey     []byte
	lastSeq     uint64
	blockOffset uint64
	blockLen    uint32
}

// sstableMeta holds manifest metadata for a persisted immutable SSTable.
type sstableMeta struct {
	ID         uint64
	Level      int
	SizeBytes  int64
	MinKey     []byte
	MaxKey     []byte
	MaxSeq     uint64
	EntryCount uint64
}

// sstableReader provides verified point lookups and forward/reverse iteration
// over an immutable SSTable file.
type sstableReader struct {
	meta   sstableMeta
	path   string
	file   *os.File
	index  []sparseIndexEntry
	bloom  *BloomFilter
	closed atomic.Bool
	mu     sync.Mutex
}

func buildSSTable(dir string, id uint64, level int, entries []internalEntry, fpRate float64) (readerOut *sstableReader, retErr error) {
	if len(entries) == 0 {
		return nil, errors.New("storage: cannot build empty sstable")
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("storage: create sst dir: %w", err)
	}

	finalPath := filepath.Join(dir, fmt.Sprintf("sst-%016d.sst", id))
	tmpPath := filepath.Clean(finalPath + ".tmp")

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) //nolint:gosec // tmpPath inside dir
	if err != nil {
		return nil, fmt.Errorf("storage: create tmp sstable: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			retErr = errors.Join(retErr, f.Close(), os.Remove(tmpPath))
		}
	}()

	var (
		offset     uint64
		sparse     []sparseIndexEntry
		blockBuf   bytes.Buffer
		blockCount uint32
		maxSeq     uint64
		lastRawKey []byte
		lastSeq    uint64
		bloomKeys  = make([][]byte, 0, len(entries))
	)

	flushBlock := func() error {
		if blockCount == 0 {
			return nil
		}
		raw := make([]byte, 4+blockBuf.Len()+4)
		binary.LittleEndian.PutUint32(raw[0:4], blockCount)
		copy(raw[4:4+blockBuf.Len()], blockBuf.Bytes())
		crc := crc32.Checksum(raw[:4+blockBuf.Len()], sstCastagnoli)
		binary.LittleEndian.PutUint32(raw[4+blockBuf.Len():], crc)

		if _, werr := f.Write(raw); werr != nil {
			return werr
		}
		sparse = append(sparse, sparseIndexEntry{
			lastKey:     cloneBytesOrNil(lastRawKey),
			lastSeq:     lastSeq,
			blockOffset: offset,
			blockLen:    uint32(len(raw)), //nolint:gosec // bounded by single block
		})
		offset += uint64(len(raw))
		blockBuf.Reset()
		blockCount = 0
		return nil
	}

	for _, e := range entries {
		if len(bloomKeys) == 0 || !bytes.Equal(bloomKeys[len(bloomKeys)-1], e.rawKey) {
			bloomKeys = append(bloomKeys, e.rawKey)
		}
		if e.seq > maxSeq {
			maxSeq = e.seq
		}
		lastRawKey = e.rawKey
		lastSeq = e.seq

		writeSSTEntry(&blockBuf, e)
		blockCount++
		if blockBuf.Len() >= sstableBlockTarget {
			if ferr := flushBlock(); ferr != nil {
				return nil, fmt.Errorf("storage: write sstable block: %w", ferr)
			}
		}
	}
	if ferr := flushBlock(); ferr != nil {
		return nil, fmt.Errorf("storage: write final sstable block: %w", ferr)
	}

	indexOffset := offset
	indexRaw := encodeSparseIndex(sparse)
	if _, werr := f.Write(indexRaw); werr != nil {
		return nil, fmt.Errorf("storage: write sparse index: %w", werr)
	}
	offset += uint64(len(indexRaw))

	bloomOffset := offset
	bf := NewBloomFilter(bloomKeys, fpRate)
	bloomRaw := bf.Marshal()
	if _, werr := f.Write(bloomRaw); werr != nil {
		return nil, fmt.Errorf("storage: write bloom filter: %w", werr)
	}
	offset += uint64(len(bloomRaw))

	var footer [sstableFooterSize]byte
	copy(footer[0:8], sstableMagic)
	binary.LittleEndian.PutUint64(footer[8:16], indexOffset)
	binary.LittleEndian.PutUint32(footer[16:20], uint32(len(indexRaw))) //nolint:gosec // bounded
	binary.LittleEndian.PutUint64(footer[20:28], bloomOffset)
	binary.LittleEndian.PutUint32(footer[28:32], uint32(len(bloomRaw))) //nolint:gosec // bounded
	binary.LittleEndian.PutUint64(footer[32:40], uint64(len(entries)))
	binary.LittleEndian.PutUint64(footer[40:48], maxSeq)
	binary.LittleEndian.PutUint32(footer[48:52], 0)
	footerCRC := crc32.Checksum(footer[0:52], sstCastagnoli)
	binary.LittleEndian.PutUint32(footer[52:56], footerCRC)
	if _, werr := f.Write(footer[:]); werr != nil {
		return nil, fmt.Errorf("storage: write footer: %w", werr)
	}
	totalSize := int64(offset) + sstableFooterSize //nolint:gosec // offset bounded by SSTable file size

	if err := f.Sync(); err != nil {
		return nil, fmt.Errorf("storage: sync tmp sstable: %w", err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("storage: close tmp sstable: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return nil, fmt.Errorf("storage: rename sstable: %w", err)
	}
	cleanup = false
	if err := syncPathDir(dir); err != nil {
		return nil, err
	}

	meta := sstableMeta{
		ID:         id,
		Level:      level,
		SizeBytes:  totalSize,
		MinKey:     cloneBytesOrNil(entries[0].rawKey),
		MaxKey:     cloneBytesOrNil(entries[len(entries)-1].rawKey),
		MaxSeq:     maxSeq,
		EntryCount: uint64(len(entries)),
	}
	return openSSTable(finalPath, meta)
}

func openSSTable(path string, meta sstableMeta) (readerOut *sstableReader, retErr error) {
	f, err := os.Open(filepath.Clean(path)) //nolint:gosec // path is an SSTable inside configured engine directory
	if err != nil {
		return nil, fmt.Errorf("%w: open %s: %w", ErrCorruptSSTable, filepath.Base(path), err)
	}
	closeOnErr := true
	defer func() {
		if closeOnErr {
			retErr = errors.Join(retErr, f.Close())
		}
	}()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("%w: stat %s: %w", ErrCorruptSSTable, filepath.Base(path), err)
	}
	fileSize := info.Size()
	if fileSize < sstableFooterSize {
		return nil, fmt.Errorf("%w: %s too small (%d bytes)", ErrCorruptSSTable, filepath.Base(path), fileSize)
	}

	var footer [sstableFooterSize]byte
	if _, rerr := f.ReadAt(footer[:], fileSize-sstableFooterSize); rerr != nil {
		return nil, fmt.Errorf("%w: read footer %s: %w", ErrCorruptSSTable, filepath.Base(path), rerr)
	}
	if string(footer[0:8]) != sstableMagic {
		return nil, fmt.Errorf("%w: bad magic in %s", ErrCorruptSSTable, filepath.Base(path))
	}
	wantFooterCRC := binary.LittleEndian.Uint32(footer[52:56])
	if got := crc32.Checksum(footer[0:52], sstCastagnoli); got != wantFooterCRC {
		return nil, fmt.Errorf("%w: footer crc mismatch in %s (got 0x%08x, want 0x%08x)", ErrCorruptSSTable, filepath.Base(path), got, wantFooterCRC)
	}

	indexOff := binary.LittleEndian.Uint64(footer[8:16])
	indexLen := binary.LittleEndian.Uint32(footer[16:20])
	bloomOff := binary.LittleEndian.Uint64(footer[20:28])
	bloomLen := binary.LittleEndian.Uint32(footer[28:32])
	entryCount := binary.LittleEndian.Uint64(footer[32:40])
	maxSeq := binary.LittleEndian.Uint64(footer[40:48])

	footerLimit := uint64(fileSize - sstableFooterSize) //nolint:gosec // checked >= sstableFooterSize above
	if indexOff+uint64(indexLen) > footerLimit || bloomOff+uint64(bloomLen) > footerLimit {
		return nil, fmt.Errorf("%w: invalid section bounds in %s", ErrCorruptSSTable, filepath.Base(path))
	}

	indexRaw := make([]byte, indexLen)
	if _, ierr := f.ReadAt(indexRaw, int64(indexOff)); ierr != nil { //nolint:gosec // bounded by fileSize
		return nil, fmt.Errorf("%w: read sparse index %s: %w", ErrCorruptSSTable, filepath.Base(path), ierr)
	}
	sparse, err := decodeSparseIndex(indexRaw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}

	bloomRaw := make([]byte, bloomLen)
	if _, berr := f.ReadAt(bloomRaw, int64(bloomOff)); berr != nil { //nolint:gosec // bounded by fileSize
		return nil, fmt.Errorf("%w: read bloom %s: %w", ErrCorruptSSTable, filepath.Base(path), berr)
	}
	bf, err := UnmarshalBloomFilter(bloomRaw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}

	meta.SizeBytes = fileSize
	meta.EntryCount = entryCount
	meta.MaxSeq = maxSeq
	closeOnErr = false
	return &sstableReader{
		meta:  meta,
		path:  path,
		file:  f,
		index: sparse,
		bloom: bf,
	}, nil
}

func (r *sstableReader) readBlock(idx int) ([]internalEntry, error) {
	if idx < 0 || idx >= len(r.index) {
		return nil, nil
	}
	if r.closed.Load() {
		return nil, ErrClosed
	}
	ie := r.index[idx]
	if ie.blockLen < 8 || ie.blockLen > sstableMaxBlockBytes {
		return nil, fmt.Errorf("%w: invalid block length %d", ErrCorruptSSTable, ie.blockLen)
	}
	raw := make([]byte, ie.blockLen)
	r.mu.Lock()
	if r.closed.Load() {
		r.mu.Unlock()
		return nil, ErrClosed
	}
	_, err := r.file.ReadAt(raw, int64(ie.blockOffset)) //nolint:gosec // validated offset
	r.mu.Unlock()
	if err != nil {
		return nil, fmt.Errorf("%w: read block %d: %w", ErrCorruptSSTable, idx, err)
	}
	return decodeDataBlock(raw)
}

func (r *sstableReader) get(rawKey []byte, readSeq uint64, onBloom func(mayContain, found bool)) (internalEntry, bool, error) {
	if len(r.meta.MinKey) > 0 && bytes.Compare(rawKey, r.meta.MinKey) < 0 {
		return internalEntry{}, false, nil
	}
	if len(r.meta.MaxKey) > 0 && bytes.Compare(rawKey, r.meta.MaxKey) > 0 {
		return internalEntry{}, false, nil
	}
	if !r.bloom.MayContain(rawKey) {
		if onBloom != nil {
			onBloom(false, false)
		}
		return internalEntry{}, false, nil
	}

	// Binary search sparse index for the first block whose lastKey >= rawKey
	// (or >= (rawKey, readSeq) when same key spans blocks).
	blockIdx := sort.Search(len(r.index), func(i int) bool {
		return compareInternal(r.index[i].lastKey, r.index[i].lastSeq, rawKey, readSeq) >= 0
	})
	if blockIdx >= len(r.index) {
		if onBloom != nil {
			onBloom(true, false)
		}
		return internalEntry{}, false, nil
	}

	for b := blockIdx; b < len(r.index); b++ {
		entries, err := r.readBlock(b)
		if err != nil {
			return internalEntry{}, false, err
		}
		if len(entries) == 0 {
			continue
		}
		if bytes.Compare(entries[0].rawKey, rawKey) > 0 {
			break
		}
		for _, e := range entries {
			cmp := bytes.Compare(e.rawKey, rawKey)
			if cmp > 0 {
				if onBloom != nil {
					onBloom(true, false)
				}
				return internalEntry{}, false, nil
			}
			if cmp == 0 && e.seq <= readSeq {
				if onBloom != nil {
					onBloom(true, true)
				}
				return e, true, nil
			}
		}
	}
	if onBloom != nil {
		onBloom(true, false)
	}
	return internalEntry{}, false, nil
}

func (r *sstableReader) newIter(startRaw, endRaw []byte, readSeq uint64, reverse bool) internalSourceIter {
	if reverse {
		return &sstReverseIter{
			r:        r,
			startRaw: startRaw,
			endRaw:   endRaw,
			readSeq:  readSeq,
		}
	}
	return &sstForwardIter{
		r:        r,
		startRaw: startRaw,
		endRaw:   endRaw,
		readSeq:  readSeq,
	}
}

func (r *sstableReader) close() error {
	if !r.closed.CompareAndSwap(false, true) {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.file != nil {
		err := r.file.Close()
		r.file = nil
		return err
	}
	return nil
}

type sstForwardIter struct {
	r        *sstableReader
	startRaw []byte
	endRaw   []byte
	readSeq  uint64
	started  bool
	blockIdx int
	entries  []internalEntry
	entryIdx int
	cur      internalEntry
	err      error
}

func (it *sstForwardIter) Next() bool {
	if it.err != nil {
		return false
	}
	if !it.started {
		it.started = true
		if len(it.r.index) == 0 {
			return false
		}
		if len(it.startRaw) == 0 {
			it.blockIdx = 0
		} else {
			it.blockIdx = sort.Search(len(it.r.index), func(i int) bool {
				return bytes.Compare(it.r.index[i].lastKey, it.startRaw) >= 0
			})
		}
		it.entryIdx = 0
		it.entries = nil
	}

	for {
		if it.entryIdx >= len(it.entries) {
			if it.blockIdx >= len(it.r.index) {
				return false
			}
			entries, err := it.r.readBlock(it.blockIdx)
			if err != nil {
				it.err = err
				return false
			}
			it.blockIdx++
			it.entries = entries
			it.entryIdx = 0
			if len(it.entries) == 0 {
				continue
			}
			// Jump straight to startRaw within first loaded block.
			if len(it.startRaw) > 0 && bytes.Compare(it.entries[0].rawKey, it.startRaw) < 0 {
				it.entryIdx = sort.Search(len(it.entries), func(i int) bool {
					return bytes.Compare(it.entries[i].rawKey, it.startRaw) >= 0
				})
				if it.entryIdx >= len(it.entries) {
					continue
				}
			}
		}

		e := it.entries[it.entryIdx]
		it.entryIdx++
		if len(it.endRaw) > 0 && bytes.Compare(e.rawKey, it.endRaw) >= 0 {
			return false
		}
		if e.seq > it.readSeq {
			continue
		}
		it.cur = e
		return true
	}
}

func (it *sstForwardIter) Entry() internalEntry { return it.cur }
func (it *sstForwardIter) Err() error           { return it.err }
func (it *sstForwardIter) Close() error         { it.entries = nil; return nil }

// sstReverseIter yields at most the newest visible entry (seq <= readSeq) per distinct
// rawKey in [startRaw, endRaw) ordered rawKey DESC.
type sstReverseIter struct {
	r           *sstableReader
	startRaw    []byte
	endRaw      []byte
	readSeq     uint64
	started     bool
	blockIdx    int
	blockUnique []internalEntry // newest visible per key in ascending order within current block
	pos         int
	lastEmitted []byte
	cur         internalEntry
	err         error
}

func (it *sstReverseIter) Next() bool {
	if it.err != nil {
		return false
	}
	if !it.started {
		it.started = true
		if len(it.r.index) == 0 {
			return false
		}
		if len(it.endRaw) == 0 {
			it.blockIdx = len(it.r.index) - 1
		} else {
			idx := sort.Search(len(it.r.index), func(i int) bool {
				return bytes.Compare(it.r.index[i].lastKey, it.endRaw) >= 0
			})
			if idx >= len(it.r.index) {
				idx = len(it.r.index) - 1
			}
			it.blockIdx = idx
		}
		it.pos = -1
	}

	for {
		if it.pos < 0 {
			if it.blockIdx < 0 {
				return false
			}
			entries, err := it.r.readBlock(it.blockIdx)
			if err != nil {
				it.err = err
				return false
			}
			it.blockIdx--
			it.blockUnique = it.blockUnique[:0]
			var seenKey []byte
			for _, e := range entries {
				if bytes.Compare(e.rawKey, it.startRaw) < 0 {
					continue
				}
				if len(it.endRaw) > 0 && bytes.Compare(e.rawKey, it.endRaw) >= 0 {
					continue
				}
				if e.seq > it.readSeq {
					continue
				}
				if seenKey != nil && bytes.Equal(e.rawKey, seenKey) {
					continue
				}
				seenKey = e.rawKey
				it.blockUnique = append(it.blockUnique, e)
			}
			it.pos = len(it.blockUnique) - 1
			continue
		}

		e := it.blockUnique[it.pos]
		it.pos--
		// Same key may span two blocks if older versions spilled into the next block;
		// descending blocks means the next block has newer versions,Wait:
		// entries are (rawKey ASC, seq DESC), so across blocks:
		// block K holds newer seqs (smaller blockIdx) and block K+1 holds older seqs!
		// Wait: when iterating blockIdx from high -> low, block K+1 comes BEFORE block K!
		// That means an older version in block K+1 would be visited BEFORE a newer version in block K!
		// Guard against spanning keys across block boundary cleanly:
		if it.pos < 0 && it.blockIdx >= 0 && bytes.Equal(it.r.index[it.blockIdx].lastKey, e.rawKey) {
			// Check earlier block(s) for a newer visible version of the same key!
			newer := it.findNewerInEarlierBlocks(e.rawKey, e)
			if it.err != nil {
				return false
			}
			e = newer
		}
		if it.lastEmitted != nil && bytes.Equal(e.rawKey, it.lastEmitted) {
			continue
		}
		it.lastEmitted = e.rawKey
		it.cur = e
		return true
	}
}

func (it *sstReverseIter) findNewerInEarlierBlocks(rawKey []byte, best internalEntry) internalEntry {
	for b := it.blockIdx; b >= 0; b-- {
		if !bytes.Equal(it.r.index[b].lastKey, rawKey) {
			// Earlier block might still end at rawKey or have entries for rawKey only if lastKey >= rawKey.
			if bytes.Compare(it.r.index[b].lastKey, rawKey) < 0 {
				break
			}
		}
		entries, err := it.r.readBlock(b)
		if err != nil {
			it.err = err
			return best
		}
		for _, cand := range entries {
			if bytes.Equal(cand.rawKey, rawKey) && cand.seq <= it.readSeq && cand.seq > best.seq {
				best = cand
			}
		}
		if len(entries) > 0 && bytes.Compare(entries[0].rawKey, rawKey) < 0 {
			break
		}
	}
	return best
}

func (it *sstReverseIter) Entry() internalEntry { return it.cur }
func (it *sstReverseIter) Err() error           { return it.err }
func (it *sstReverseIter) Close() error         { it.blockUnique = nil; return nil }

func writeSSTEntry(buf *bytes.Buffer, e internalEntry) {
	var hdr [17]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(e.rawKey))) //nolint:gosec // bounded
	binary.LittleEndian.PutUint64(hdr[4:12], e.seq)
	hdr[12] = e.kind
	if e.value == nil {
		binary.LittleEndian.PutUint32(hdr[13:17], 0xFFFFFFFF)
		buf.Write(hdr[:])
		buf.Write(e.rawKey)
		return
	}
	binary.LittleEndian.PutUint32(hdr[13:17], uint32(len(e.value))) //nolint:gosec // bounded
	buf.Write(hdr[:])
	buf.Write(e.rawKey)
	buf.Write(e.value)
}

func decodeDataBlock(raw []byte) ([]internalEntry, error) {
	if len(raw) < 8 {
		return nil, fmt.Errorf("%w: data block too short", ErrCorruptSSTable)
	}
	payloadEnd := len(raw) - 4
	wantCRC := binary.LittleEndian.Uint32(raw[payloadEnd:])
	if got := crc32.Checksum(raw[:payloadEnd], sstCastagnoli); got != wantCRC {
		return nil, fmt.Errorf("%w: data block crc mismatch (got 0x%08x, want 0x%08x)", ErrCorruptSSTable, got, wantCRC)
	}
	count := binary.LittleEndian.Uint32(raw[0:4])
	pos := 4
	if int(count) > payloadEnd {
		return nil, fmt.Errorf("%w: impossible block entry count %d", ErrCorruptSSTable, count)
	}
	entries := make([]internalEntry, 0, count)
	for range count {
		if pos+17 > payloadEnd {
			return nil, fmt.Errorf("%w: truncated block entry header", ErrCorruptSSTable)
		}
		klen := binary.LittleEndian.Uint32(raw[pos : pos+4])
		seq := binary.LittleEndian.Uint64(raw[pos+4 : pos+12])
		kind := raw[pos+12]
		vlen := binary.LittleEndian.Uint32(raw[pos+13 : pos+17])
		pos += 17
		if kind != entryKindValue && kind != entryKindDelete {
			return nil, fmt.Errorf("%w: invalid entry kind %d", ErrCorruptSSTable, kind)
		}
		if int(klen) < 1 || int(klen) > payloadEnd-pos {
			return nil, fmt.Errorf("%w: invalid block key len %d", ErrCorruptSSTable, klen)
		}
		rk := make([]byte, klen)
		copy(rk, raw[pos:pos+int(klen)])
		pos += int(klen)

		var val []byte
		if vlen != 0xFFFFFFFF {
			if int(vlen) > payloadEnd-pos {
				return nil, fmt.Errorf("%w: invalid block val len %d", ErrCorruptSSTable, vlen)
			}
			val = make([]byte, vlen)
			copy(val, raw[pos:pos+int(vlen)])
			pos += int(vlen)
		}
		entries = append(entries, internalEntry{
			rawKey: rk,
			seq:    seq,
			kind:   kind,
			value:  val,
		})
	}
	if pos != payloadEnd {
		return nil, fmt.Errorf("%w: trailing block bytes", ErrCorruptSSTable)
	}
	return entries, nil
}

func encodeSparseIndex(entries []sparseIndexEntry) []byte {
	var buf bytes.Buffer
	var num [4]byte
	binary.LittleEndian.PutUint32(num[:], uint32(len(entries))) //nolint:gosec // bounded
	buf.Write(num[:])
	for _, ie := range entries {
		var hdr [24]byte
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(ie.lastKey))) //nolint:gosec // bounded
		binary.LittleEndian.PutUint64(hdr[4:12], ie.lastSeq)
		binary.LittleEndian.PutUint64(hdr[12:20], ie.blockOffset)
		binary.LittleEndian.PutUint32(hdr[20:24], ie.blockLen)
		buf.Write(hdr[:])
		buf.Write(ie.lastKey)
	}
	crc := crc32.Checksum(buf.Bytes(), sstCastagnoli)
	var cbuf [4]byte
	binary.LittleEndian.PutUint32(cbuf[:], crc)
	buf.Write(cbuf[:])
	return buf.Bytes()
}

func decodeSparseIndex(raw []byte) ([]sparseIndexEntry, error) {
	if len(raw) < 8 {
		return nil, fmt.Errorf("%w: sparse index too short", ErrCorruptSSTable)
	}
	payloadEnd := len(raw) - 4
	wantCRC := binary.LittleEndian.Uint32(raw[payloadEnd:])
	if got := crc32.Checksum(raw[:payloadEnd], sstCastagnoli); got != wantCRC {
		return nil, fmt.Errorf("%w: sparse index crc mismatch (got 0x%08x, want 0x%08x)", ErrCorruptSSTable, got, wantCRC)
	}
	count := binary.LittleEndian.Uint32(raw[0:4])
	pos := 4
	if int(count) > payloadEnd {
		return nil, fmt.Errorf("%w: impossible sparse index count %d", ErrCorruptSSTable, count)
	}
	out := make([]sparseIndexEntry, 0, count)
	for range count {
		if pos+24 > payloadEnd {
			return nil, fmt.Errorf("%w: truncated sparse index entry", ErrCorruptSSTable)
		}
		klen := binary.LittleEndian.Uint32(raw[pos : pos+4])
		lastSeq := binary.LittleEndian.Uint64(raw[pos+4 : pos+12])
		blockOff := binary.LittleEndian.Uint64(raw[pos+12 : pos+20])
		blockLen := binary.LittleEndian.Uint32(raw[pos+20 : pos+24])
		pos += 24
		if int(klen) < 1 || int(klen) > payloadEnd-pos {
			return nil, fmt.Errorf("%w: invalid sparse index key len %d", ErrCorruptSSTable, klen)
		}
		lk := make([]byte, klen)
		copy(lk, raw[pos:pos+int(klen)])
		pos += int(klen)
		out = append(out, sparseIndexEntry{
			lastKey:     lk,
			lastSeq:     lastSeq,
			blockOffset: blockOff,
			blockLen:    blockLen,
		})
	}
	if pos != payloadEnd {
		return nil, fmt.Errorf("%w: trailing sparse index bytes", ErrCorruptSSTable)
	}
	return out, nil
}

func syncPathDir(dir string) error {
	d, err := os.Open(filepath.Clean(dir)) //nolint:gosec // directory path owned by storage engine
	if err != nil {
		return fmt.Errorf("storage: open dir %s for sync: %w", dir, err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return fmt.Errorf("storage: sync dir %s: %w", dir, syncErr)
	}
	return closeErr
}

// DecodeSSTableBlockForFuzz exposes block decoding for native fuzz testing (Phase 8 / Phase 1).
func DecodeSSTableBlockForFuzz(raw []byte) error {
	_, err := decodeDataBlock(raw)
	return err
}

// DecodeSparseIndexForFuzz exposes sparse index decoding for native fuzz testing.
func DecodeSparseIndexForFuzz(raw []byte) error {
	_, err := decodeSparseIndex(raw)
	return err
}

// VerifySSTableFile checks the footer, sparse index, bloom filter, and all data blocks of path.
func VerifySSTableFile(path string) (retErr error) {
	r, err := openSSTable(path, sstableMeta{})
	if err != nil {
		return err
	}
	defer func() {
		retErr = errors.Join(retErr, r.close())
	}()
	for i := range r.index {
		if _, berr := r.readBlock(i); berr != nil {
			return berr
		}
	}
	return nil
}

// ValidateSSTableReader sanity helper unused outside package; keep clean.
var _ = io.EOF
