package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"sync"
)

const (
	lsmWALHeaderSize   = 9 // len(4) + crc32c(4) + type(1)
	lsmWALRecordBatch  = uint8(1)
	lsmWALMaxFrameSize = 64 * 1024 * 1024
)

var (
	lsmWALPattern    = regexp.MustCompile(`^wal-(\d{16})\.lsm$`)
	lsmWALCastagnoli = crc32.MakeTable(crc32.Castagnoli)
	errLSMWALTorn    = errors.New("storage: torn lsm wal tail")
)

type lsmWALBatch struct {
	walNum  uint64
	entries []internalEntry
}

type lsmWALFile struct {
	num  uint64
	path string
	size int64
}

// lsmWAL provides durable storage-engine write-ahead logging independent of
// Raft's consensus WAL. Each batch record is CRC32C-checksummed.
type lsmWAL struct {
	mu      sync.Mutex
	dir     string
	syncWAL bool
	logger  *slog.Logger
	files   []*lsmWALFile
	cur     *os.File
	curNum  uint64
	curSize int64
	closed  bool
}

func openLSMWAL(dir string, minWALNum uint64, syncWAL bool, logger *slog.Logger) (*lsmWAL, []lsmWALBatch, uint64, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, nil, 0, fmt.Errorf("storage: create lsm wal dir: %w", err)
	}

	files, err := listLSMWALFiles(dir)
	if err != nil {
		return nil, nil, 0, err
	}

	w := &lsmWAL{
		dir:     dir,
		syncWAL: syncWAL,
		logger:  logger,
	}

	var batches []lsmWALBatch
	maxNum := minWALNum
	for i, wf := range files {
		if wf.num > maxNum {
			maxNum = wf.num
		}
		isLast := i == len(files)-1
		flags := os.O_RDONLY
		if isLast {
			flags = os.O_RDWR
		}
		f, oerr := os.OpenFile(wf.path, flags, 0o600) //nolint:gosec // wf.path is inside dir
		if oerr != nil {
			return nil, nil, 0, fmt.Errorf("storage: open lsm wal %s: %w", wf.path, oerr)
		}
		info, serr := f.Stat()
		if serr != nil {
			return nil, nil, 0, errors.Join(serr, f.Close())
		}
		fileSize := info.Size()
		br := bufio.NewReader(f)
		var offset int64
		for {
			entries, n, rerr := decodeLSMWALRecord(br)
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				isTorn := isLast && (errors.Is(rerr, errLSMWALTorn) || offset+n == fileSize)
				if !isTorn {
					return nil, nil, 0, errors.Join(fmt.Errorf("%w: %s offset %d: %w", ErrCorruptWAL, filepath.Base(wf.path), offset, rerr), f.Close())
				}
				logger.Warn("storage: truncating torn lsm wal tail", "file", filepath.Base(wf.path), "offset", offset, "err", rerr)
				if terr := f.Truncate(offset); terr != nil {
					return nil, nil, 0, errors.Join(terr, f.Close())
				}
				if ferr := f.Sync(); ferr != nil {
					return nil, nil, 0, errors.Join(ferr, f.Close())
				}
				break
			}
			offset += n
			batches = append(batches, lsmWALBatch{walNum: wf.num, entries: entries})
		}
		wf.size = offset
		if isLast {
			if _, skErr := f.Seek(offset, io.SeekStart); skErr != nil {
				return nil, nil, 0, errors.Join(skErr, f.Close())
			}
			w.cur = f
			w.curNum = wf.num
			w.curSize = offset
		} else {
			if cerr := f.Close(); cerr != nil {
				return nil, nil, 0, cerr
			}
		}
		w.files = append(w.files, wf)
	}

	if w.cur == nil {
		num := max(minWALNum, maxNum+1)
		if num == 0 {
			num = 1
		}
		if err := w.openNewSegmentLocked(num); err != nil {
			return nil, nil, 0, err
		}
		maxNum = num
	}

	return w, batches, maxNum, nil
}

func (w *lsmWAL) openNewSegmentLocked(num uint64) error {
	path := filepath.Join(w.dir, fmt.Sprintf("wal-%016d.lsm", num))
	f, err := os.OpenFile(filepath.Clean(path), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600) //nolint:gosec // constructed inside w.dir
	if err != nil {
		return fmt.Errorf("storage: create lsm wal %s: %w", path, err)
	}
	if err := syncPathDir(w.dir); err != nil {
		return errors.Join(err, f.Close())
	}
	if w.cur != nil {
		if err := w.cur.Close(); err != nil {
			return errors.Join(err, f.Close())
		}
	}
	w.cur = f
	w.curNum = num
	w.curSize = 0
	w.files = append(w.files, &lsmWALFile{num: num, path: path})
	return nil
}

func (w *lsmWAL) rotate(newNum uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.syncWAL && w.cur != nil {
		if err := w.cur.Sync(); err != nil {
			return fmt.Errorf("storage: sync lsm wal before rotate: %w", err)
		}
	}
	return w.openNewSegmentLocked(newNum)
}

func (w *lsmWAL) appendBatch(entries []internalEntry) error {
	if len(entries) == 0 {
		return nil
	}
	frame, err := encodeLSMWALRecord(entries)
	if err != nil {
		return err
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if _, err := w.cur.Write(frame); err != nil {
		return fmt.Errorf("storage: write lsm wal batch: %w", err)
	}
	w.curSize += int64(len(frame))
	if w.syncWAL {
		if err := w.cur.Sync(); err != nil {
			return fmt.Errorf("storage: fsync lsm wal: %w", err)
		}
	}
	return nil
}

func (w *lsmWAL) deleteBefore(minKeepNum uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	var kept []*lsmWALFile
	for _, wf := range w.files {
		if wf.num < minKeepNum && wf.num != w.curNum {
			if err := os.Remove(wf.path); err != nil && !errors.Is(err, os.ErrNotExist) {
				kept = append(kept, wf)
				continue
			}
			continue
		}
		kept = append(kept, wf)
	}
	w.files = kept
	return syncPathDir(w.dir)
}

func (w *lsmWAL) totalBytes() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	var total int64
	for _, wf := range w.files {
		if wf.num == w.curNum {
			total += w.curSize
		} else {
			total += wf.size
		}
	}
	return total
}

func (w *lsmWAL) close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.cur == nil {
		return nil
	}
	var errs []error
	if w.syncWAL {
		if err := w.cur.Sync(); err != nil {
			errs = append(errs, err)
		}
	}
	if err := w.cur.Close(); err != nil {
		errs = append(errs, err)
	}
	w.cur = nil
	return errors.Join(errs...)
}

func encodeLSMWALRecord(entries []internalEntry) ([]byte, error) {
	payloadSize := 4
	for _, e := range entries {
		payloadSize += 8 + 1 + 4 + len(e.rawKey) + 4 + len(e.value)
	}
	if payloadSize > lsmWALMaxFrameSize {
		return nil, fmt.Errorf("%w: batch size %d exceeds max %d", ErrCorruptWAL, payloadSize, lsmWALMaxFrameSize)
	}

	frame := make([]byte, lsmWALHeaderSize+payloadSize)
	binary.LittleEndian.PutUint32(frame[0:4], uint32(payloadSize)) //nolint:gosec // bounded by lsmWALMaxFrameSize
	frame[8] = lsmWALRecordBatch

	pos := lsmWALHeaderSize
	binary.LittleEndian.PutUint32(frame[pos:pos+4], uint32(len(entries))) //nolint:gosec // bounded by lsmWALMaxFrameSize
	pos += 4
	for _, e := range entries {
		binary.LittleEndian.PutUint64(frame[pos:pos+8], e.seq)
		pos += 8
		frame[pos] = e.kind
		pos++
		binary.LittleEndian.PutUint32(frame[pos:pos+4], uint32(len(e.rawKey))) //nolint:gosec // bounded
		pos += 4
		copy(frame[pos:], e.rawKey)
		pos += len(e.rawKey)
		if e.value == nil {
			binary.LittleEndian.PutUint32(frame[pos:pos+4], 0xFFFFFFFF)
			pos += 4
		} else {
			binary.LittleEndian.PutUint32(frame[pos:pos+4], uint32(len(e.value))) //nolint:gosec // bounded
			pos += 4
			copy(frame[pos:], e.value)
			pos += len(e.value)
		}
	}
	sum := crc32.Checksum(frame[8:], lsmWALCastagnoli)
	binary.LittleEndian.PutUint32(frame[4:8], sum)
	return frame, nil
}

func decodeLSMWALRecord(r io.Reader) ([]internalEntry, int64, error) {
	var hdr [lsmWALHeaderSize]byte
	n, err := io.ReadFull(r, hdr[:])
	if err != nil {
		if errors.Is(err, io.EOF) && n == 0 {
			return nil, 0, io.EOF
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, int64(n), fmt.Errorf("%w: partial header (%d bytes)", errLSMWALTorn, n)
		}
		return nil, int64(n), err
	}

	payloadLen := binary.LittleEndian.Uint32(hdr[0:4])
	wantCRC := binary.LittleEndian.Uint32(hdr[4:8])
	recType := hdr[8]
	if payloadLen == 0 || payloadLen > lsmWALMaxFrameSize {
		return nil, int64(n), fmt.Errorf("%w: invalid payload len %d", ErrCorruptWAL, payloadLen)
	}
	if recType != lsmWALRecordBatch {
		return nil, int64(n), fmt.Errorf("%w: unknown record type %d", ErrCorruptWAL, recType)
	}

	payload := make([]byte, payloadLen)
	pn, perr := io.ReadFull(r, payload)
	totalRead := int64(n) + int64(pn)
	if perr != nil {
		if errors.Is(perr, io.EOF) || errors.Is(perr, io.ErrUnexpectedEOF) {
			return nil, totalRead, fmt.Errorf("%w: partial payload (%d of %d bytes)", errLSMWALTorn, pn, payloadLen)
		}
		return nil, totalRead, perr
	}

	h := crc32.New(lsmWALCastagnoli)
	_, _ = h.Write([]byte{recType})
	_, _ = h.Write(payload)
	if gotCRC := h.Sum32(); gotCRC != wantCRC {
		return nil, totalRead, fmt.Errorf("%w: crc32c mismatch (got 0x%08x, want 0x%08x)", ErrCorruptWAL, gotCRC, wantCRC)
	}

	if len(payload) < 4 {
		return nil, totalRead, fmt.Errorf("%w: short batch header", ErrCorruptWAL)
	}
	count := binary.LittleEndian.Uint32(payload[0:4])
	pos := 4
	if int(count) > len(payload) {
		return nil, totalRead, fmt.Errorf("%w: impossible op count %d", ErrCorruptWAL, count)
	}
	entries := make([]internalEntry, 0, count)
	for range count {
		if pos+8+1+4 > len(payload) {
			return nil, totalRead, fmt.Errorf("%w: truncated entry header", ErrCorruptWAL)
		}
		seq := binary.LittleEndian.Uint64(payload[pos : pos+8])
		pos += 8
		kind := payload[pos]
		pos++
		if kind != entryKindValue && kind != entryKindDelete {
			return nil, totalRead, fmt.Errorf("%w: invalid entry kind %d", ErrCorruptWAL, kind)
		}
		klen := binary.LittleEndian.Uint32(payload[pos : pos+4])
		pos += 4
		if int(klen) > len(payload)-pos || int(klen) < 1 {
			return nil, totalRead, fmt.Errorf("%w: invalid key len %d", ErrCorruptWAL, klen)
		}
		rawKey := make([]byte, klen)
		copy(rawKey, payload[pos:pos+int(klen)])
		pos += int(klen)

		if pos+4 > len(payload) {
			return nil, totalRead, fmt.Errorf("%w: missing val len", ErrCorruptWAL)
		}
		vlen := binary.LittleEndian.Uint32(payload[pos : pos+4])
		pos += 4
		var val []byte
		if vlen != 0xFFFFFFFF {
			if int(vlen) > len(payload)-pos {
				return nil, totalRead, fmt.Errorf("%w: invalid val len %d", ErrCorruptWAL, vlen)
			}
			val = make([]byte, vlen)
			copy(val, payload[pos:pos+int(vlen)])
			pos += int(vlen)
		}
		entries = append(entries, internalEntry{
			rawKey: rawKey,
			seq:    seq,
			kind:   kind,
			value:  val,
		})
	}
	if pos != len(payload) {
		return nil, totalRead, fmt.Errorf("%w: trailing batch bytes (%d)", ErrCorruptWAL, len(payload)-pos)
	}
	return entries, totalRead, nil
}

func listLSMWALFiles(dir string) ([]*lsmWALFile, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("storage: read lsm wal dir: %w", err)
	}
	var out []*lsmWALFile
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		m := lsmWALPattern.FindStringSubmatch(entry.Name())
		if m == nil {
			continue
		}
		num, perr := strconv.ParseUint(m[1], 10, 64)
		if perr != nil {
			continue
		}
		out = append(out, &lsmWALFile{
			num:  num,
			path: filepath.Join(dir, entry.Name()),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].num < out[j].num })
	return out, nil
}
