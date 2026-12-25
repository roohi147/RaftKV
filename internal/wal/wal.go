package wal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"time"
)

const (
	// DefaultSegmentSize is 64 MiB per §5.1.
	DefaultSegmentSize int64 = 64 * 1024 * 1024

	// DefaultBatchWindow is the 2 ms group-commit window per §5.1.
	DefaultBatchWindow = 2 * time.Millisecond

	segmentPrefix = "wal-"
	segmentSuffix = ".log"
)

var segmentFilePattern = regexp.MustCompile(`^wal-(\d{16})\.log$`)

// SyncPolicy controls when WAL writes are flushed to durable storage.
type SyncPolicy int

const (
	// SyncAlways fsyncs every write before returning.
	SyncAlways SyncPolicy = iota
	// SyncBatch defers fsync by up to BatchWindow (default 2 ms) to coalesce
	// concurrent WAL callers; under a single writer (the Raft event loop),
	// this acts as a fixed 2 ms flush delay window rather than multi-writer group commit.
	SyncBatch
)

// Options configures a WAL instance.
type Options struct {
	Dir         string
	SegmentSize int64
	SyncPolicy  SyncPolicy
	BatchWindow time.Duration
	Logger      *slog.Logger
	OnSync      func(time.Duration)
}

// RecoveryState holds all state reconstructed by Open from existing WAL segments.
type RecoveryState struct {
	Entries           []Entry
	HardState         HardState
	HasHardState      bool
	SnapshotMarker    SnapshotMarker
	HasSnapshotMarker bool
	TruncatedTails    int
}

type entrySpan struct {
	index     uint64
	endOffset int64
}

type segment struct {
	path       string
	firstIndex uint64
	lastIndex  uint64
	size       int64
	entries    []entrySpan
}

type syncReq struct {
	done chan error
}

// WAL is a segmented, CRC32C-checksummed write-ahead log.
type WAL struct {
	mu   sync.Mutex
	opts Options

	segments        []*segment
	curFile         *os.File
	lastEntryIndex  uint64
	lastHardState   HardState
	hasHardState    bool
	lastSnapMarker  SnapshotMarker
	hasSnapMarker   bool
	hardStateAtEnd  bool
	snapMarkerAtEnd bool
	closed          bool
	batchCh         chan syncReq
	stopCh          chan struct{}
	batchWg         sync.WaitGroup
}

// Open opens or creates a WAL in opts.Dir, replays all segments, truncates any
// torn tail on the final segment, and refuses to start on mid-log corruption.
func Open(opts Options) (*WAL, RecoveryState, error) {
	if opts.Dir == "" {
		return nil, RecoveryState{}, errors.New("wal: Dir is required")
	}
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = DefaultSegmentSize
	}
	if opts.BatchWindow <= 0 {
		opts.BatchWindow = DefaultBatchWindow
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}

	if err := os.MkdirAll(opts.Dir, 0o750); err != nil {
		return nil, RecoveryState{}, fmt.Errorf("wal: create dir: %w", err)
	}

	segs, err := listSegments(opts.Dir)
	if err != nil {
		return nil, RecoveryState{}, err
	}

	w := &WAL{
		opts: opts,
	}

	var state RecoveryState
	if len(segs) == 0 {
		segPath := segmentPath(opts.Dir, 1)
		f, cerr := createSegmentFile(segPath)
		if cerr != nil {
			return nil, RecoveryState{}, cerr
		}
		if ferr := syncDir(opts.Dir); ferr != nil {
			return nil, RecoveryState{}, errors.Join(ferr, f.Close())
		}
		w.segments = []*segment{{path: segPath, firstIndex: 1}}
		w.curFile = f
	} else {
		state, err = w.recoverSegments(segs)
		if err != nil {
			return nil, RecoveryState{}, err
		}
	}

	if opts.SyncPolicy == SyncBatch {
		w.batchCh = make(chan syncReq, 64)
		w.stopCh = make(chan struct{})
		w.batchWg.Add(1)
		go w.batchSyncLoop()
	}

	return w, state, nil
}

func (w *WAL) recoverSegments(segs []*segment) (RecoveryState, error) {
	var state RecoveryState

	for i, seg := range segs {
		isLast := i == len(segs)-1
		flags := os.O_RDONLY
		if isLast {
			flags = os.O_RDWR
		}

		f, err := os.OpenFile(seg.path, flags, 0o600)
		if err != nil {
			return RecoveryState{}, fmt.Errorf("wal: open segment %s: %w", seg.path, err)
		}

		info, err := f.Stat()
		if err != nil {
			return RecoveryState{}, errors.Join(fmt.Errorf("wal: stat segment %s: %w", seg.path, err), f.Close())
		}
		fileSize := info.Size()

		br := bufio.NewReader(f)
		var offset int64
		for {
			rec, n, rerr := DecodeRecord(br)
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				isTornTail := isLast && (errors.Is(rerr, ErrTornTail) || offset+n == fileSize)
				if !isTornTail {
					return RecoveryState{}, errors.Join(fmt.Errorf("wal: segment %s at offset %d: %w", filepath.Base(seg.path), offset, rerr), f.Close())
				}

				w.opts.Logger.Warn("wal: truncating torn tail record",
					"segment", filepath.Base(seg.path),
					"offset", offset,
					"file_size", fileSize,
					"err", rerr,
				)
				if terr := f.Truncate(offset); terr != nil {
					return RecoveryState{}, errors.Join(fmt.Errorf("wal: truncate torn tail %s: %w", seg.path, terr), f.Close())
				}
				if serr := f.Sync(); serr != nil {
					return RecoveryState{}, errors.Join(fmt.Errorf("wal: sync after torn tail truncate %s: %w", seg.path, serr), f.Close())
				}
				state.TruncatedTails++
				break
			}

			offset += n
			if aerr := w.applyRecoveredRecord(seg, offset, rec, &state); aerr != nil {
				return RecoveryState{}, errors.Join(fmt.Errorf("wal: segment %s at offset %d: %w", filepath.Base(seg.path), offset-n, aerr), f.Close())
			}
		}

		seg.size = offset
		if isLast {
			if _, serr := f.Seek(offset, io.SeekStart); serr != nil {
				return RecoveryState{}, errors.Join(fmt.Errorf("wal: seek active segment %s: %w", seg.path, serr), f.Close())
			}
			w.curFile = f
		} else {
			if cerr := f.Close(); cerr != nil {
				return RecoveryState{}, fmt.Errorf("wal: close segment %s: %w", seg.path, cerr)
			}
		}
	}

	w.segments = segs
	return state, nil
}

func (w *WAL) applyRecoveredRecord(seg *segment, endOffset int64, rec Record, state *RecoveryState) error {
	switch rec.Type {
	case RecordEntry:
		e, err := UnmarshalEntry(rec.Payload)
		if err != nil {
			return err
		}
		seg.entries = append(seg.entries, entrySpan{index: e.Index, endOffset: endOffset})
		seg.lastIndex = e.Index
		w.lastEntryIndex = e.Index
		w.hardStateAtEnd = false
		w.snapMarkerAtEnd = false
		state.Entries = append(state.Entries, e)
	case RecordHardState:
		hs, err := UnmarshalHardState(rec.Payload)
		if err != nil {
			return err
		}
		w.lastHardState = hs
		w.hasHardState = true
		w.hardStateAtEnd = true
		state.HardState = hs
		state.HasHardState = true
	case RecordSnapshotMarker:
		sm, err := UnmarshalSnapshotMarker(rec.Payload)
		if err != nil {
			return err
		}
		w.lastSnapMarker = sm
		w.hasSnapMarker = true
		w.snapMarkerAtEnd = true
		state.SnapshotMarker = sm
		state.HasSnapshotMarker = true
	default:
		return fmt.Errorf("%w: unexpected record type %d", ErrCorruptWAL, rec.Type)
	}
	return nil
}

// AppendEntries appends Raft log entries and flushes them according to SyncPolicy.
func (w *WAL) AppendEntries(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}

	frames := make([][]byte, len(entries))
	for i, e := range entries {
		payload, err := MarshalEntry(e)
		if err != nil {
			return err
		}
		frame, err := EncodeRecord(RecordEntry, payload)
		if err != nil {
			return err
		}
		frames[i] = frame
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errors.New("wal: closed")
	}

	for i, e := range entries {
		if err := w.maybeRotateLocked(); err != nil {
			w.mu.Unlock()
			return err
		}
		frame := frames[i]
		if _, err := w.curFile.Write(frame); err != nil {
			w.mu.Unlock()
			return fmt.Errorf("wal: write entry: %w", err)
		}
		cur := w.curSegmentLocked()
		cur.size += int64(len(frame))
		cur.entries = append(cur.entries, entrySpan{index: e.Index, endOffset: cur.size})
		cur.lastIndex = e.Index
		w.lastEntryIndex = e.Index
		w.hardStateAtEnd = false
		w.snapMarkerAtEnd = false
	}

	err := w.flushLocked()
	w.mu.Unlock()
	if err != nil {
		return err
	}
	return w.awaitSync()
}

// SaveHardState persists Raft HardState and flushes according to SyncPolicy.
func (w *WAL) SaveHardState(hs HardState) error {
	payload, err := MarshalHardState(hs)
	if err != nil {
		return err
	}
	frame, err := EncodeRecord(RecordHardState, payload)
	if err != nil {
		return err
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errors.New("wal: closed")
	}
	if rotErr := w.maybeRotateLocked(); rotErr != nil {
		w.mu.Unlock()
		return rotErr
	}
	if _, werr := w.curFile.Write(frame); werr != nil {
		w.mu.Unlock()
		return fmt.Errorf("wal: write hardstate: %w", werr)
	}
	cur := w.curSegmentLocked()
	cur.size += int64(len(frame))
	w.lastHardState = hs
	w.hasHardState = true
	w.hardStateAtEnd = true

	err = w.flushLocked()
	w.mu.Unlock()
	if err != nil {
		return err
	}
	return w.awaitSync()
}

// SaveSnapshotMarker persists a snapshot boundary marker and flushes according to SyncPolicy.
func (w *WAL) SaveSnapshotMarker(sm SnapshotMarker) error {
	payload := MarshalSnapshotMarker(sm)
	frame, err := EncodeRecord(RecordSnapshotMarker, payload)
	if err != nil {
		return err
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errors.New("wal: closed")
	}
	if rotErr := w.maybeRotateLocked(); rotErr != nil {
		w.mu.Unlock()
		return rotErr
	}
	if _, werr := w.curFile.Write(frame); werr != nil {
		w.mu.Unlock()
		return fmt.Errorf("wal: write snapshot marker: %w", werr)
	}
	cur := w.curSegmentLocked()
	cur.size += int64(len(frame))
	w.lastSnapMarker = sm
	w.hasSnapMarker = true
	w.snapMarkerAtEnd = true

	err = w.flushLocked()
	w.mu.Unlock()
	if err != nil {
		return err
	}
	return w.awaitSync()
}

// TruncateAfter removes all log entries with Index > index while preserving the
// latest HardState and SnapshotMarker. Always fsyncs before returning.
func (w *WAL) TruncateAfter(index uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("wal: closed")
	}

	// Find the target segment and offset right after `index`.
	targetSegIdx := -1
	var cutOffset int64
	keptSpans := 0

	for i := len(w.segments) - 1; i >= 0; i-- {
		seg := w.segments[i]
		for j := len(seg.entries) - 1; j >= 0; j-- {
			if seg.entries[j].index <= index {
				targetSegIdx = i
				cutOffset = seg.entries[j].endOffset
				keptSpans = j + 1
				break
			}
		}
		if targetSegIdx != -1 {
			break
		}
	}

	if targetSegIdx == -1 {
		// Truncating everything (either index == 0 or before first recorded entry).
		targetSegIdx = 0
		cutOffset = 0
		keptSpans = 0
	}

	// Close current file before modifying segment files.
	if err := w.curFile.Sync(); err != nil {
		return fmt.Errorf("wal: sync before truncate: %w", err)
	}
	if err := w.curFile.Close(); err != nil {
		return fmt.Errorf("wal: close before truncate: %w", err)
	}
	w.curFile = nil

	// Remove any segments strictly after targetSegIdx.
	for i := len(w.segments) - 1; i > targetSegIdx; i-- {
		if err := os.Remove(w.segments[i].path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("wal: remove truncated segment %s: %w", w.segments[i].path, err)
		}
	}
	if len(w.segments)-1 > targetSegIdx {
		if err := syncDir(w.opts.Dir); err != nil {
			return err
		}
	}

	w.segments = w.segments[:targetSegIdx+1]
	targetSeg := w.segments[targetSegIdx]
	targetSeg.entries = targetSeg.entries[:keptSpans]
	if keptSpans > 0 {
		targetSeg.lastIndex = targetSeg.entries[keptSpans-1].index
	} else {
		targetSeg.lastIndex = 0
	}

	f, err := os.OpenFile(targetSeg.path, os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("wal: reopen target segment %s: %w", targetSeg.path, err)
	}
	if terr := f.Truncate(cutOffset); terr != nil {
		return errors.Join(fmt.Errorf("wal: truncate segment %s: %w", targetSeg.path, terr), f.Close())
	}
	if _, serr := f.Seek(cutOffset, io.SeekStart); serr != nil {
		return errors.Join(fmt.Errorf("wal: seek truncated segment %s: %w", targetSeg.path, serr), f.Close())
	}

	targetSeg.size = cutOffset
	w.curFile = f
	w.lastEntryIndex = w.computeLastEntryIndexLocked()

	// Re-persist latest HardState and SnapshotMarker so truncation across an
	// intervening metadata record never drops Raft persistent state.
	if w.hasHardState {
		if err := w.writeHardStateLocked(w.lastHardState); err != nil {
			return err
		}
	}
	if w.hasSnapMarker {
		if err := w.writeSnapshotMarkerLocked(w.lastSnapMarker); err != nil {
			return err
		}
	}

	if err := w.curFile.Sync(); err != nil {
		return fmt.Errorf("wal: sync after truncate: %w", err)
	}
	return nil
}

// Compact deletes closed segments whose entries all have Index <= upToIndex.
// The active tail segment is never deleted.
func (w *WAL) Compact(upToIndex uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("wal: closed")
	}
	if len(w.segments) <= 1 {
		return nil
	}

	var remaining []*segment
	removedAny := false

	// Keep the final (active) segment unconditionally; inspect closed prefix segments.
	for i := 0; i < len(w.segments)-1; i++ {
		seg := w.segments[i]
		canDelete := false
		if len(seg.entries) > 0 && seg.lastIndex <= upToIndex {
			canDelete = true
		} else if len(seg.entries) == 0 && seg.firstIndex <= upToIndex {
			canDelete = true
		}

		if canDelete {
			if err := os.Remove(seg.path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("wal: remove compacted segment %s: %w", seg.path, err)
			}
			removedAny = true
			continue
		}
		remaining = append(remaining, seg)
	}

	remaining = append(remaining, w.segments[len(w.segments)-1])
	w.segments = remaining

	if removedAny {
		return syncDir(w.opts.Dir)
	}
	return nil
}

// Sync forces an immediate fsync of the active segment file.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.curFile == nil {
		return errors.New("wal: closed")
	}
	return w.curFile.Sync()
}

// Close flushes pending batch syncs, syncs the active segment, and closes the WAL.
func (w *WAL) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	stopCh := w.stopCh
	w.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
		w.batchWg.Wait()
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.curFile != nil {
		serr := w.curFile.Sync()
		cerr := w.curFile.Close()
		w.curFile = nil
		if serr != nil {
			return serr
		}
		return cerr
	}
	return nil
}

// SegmentFiles returns the basenames of current WAL segment files in order.
func (w *WAL) SegmentFiles() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]string, len(w.segments))
	for i, s := range w.segments {
		out[i] = filepath.Base(s.path)
	}
	return out
}

func (w *WAL) curSegmentLocked() *segment {
	return w.segments[len(w.segments)-1]
}

func (w *WAL) computeLastEntryIndexLocked() uint64 {
	for i := len(w.segments) - 1; i >= 0; i-- {
		if len(w.segments[i].entries) > 0 {
			return w.segments[i].lastIndex
		}
	}
	return 0
}

func (w *WAL) maybeRotateLocked() error {
	cur := w.curSegmentLocked()
	if cur.size < w.opts.SegmentSize || len(cur.entries) == 0 {
		return nil
	}

	if err := w.curFile.Sync(); err != nil {
		return fmt.Errorf("wal: sync before rotate: %w", err)
	}
	if err := w.curFile.Close(); err != nil {
		return fmt.Errorf("wal: close before rotate: %w", err)
	}
	w.curFile = nil

	nextFirst := w.lastEntryIndex + 1
	if nextFirst <= cur.firstIndex {
		nextFirst = cur.firstIndex + 1
	}
	nextPath := segmentPath(w.opts.Dir, nextFirst)
	f, err := createSegmentFile(nextPath)
	if err != nil {
		return err
	}
	if ferr := syncDir(w.opts.Dir); ferr != nil {
		return errors.Join(ferr, f.Close())
	}

	w.segments = append(w.segments, &segment{
		path:       nextPath,
		firstIndex: nextFirst,
	})
	w.curFile = f
	return nil
}

func (w *WAL) writeHardStateLocked(hs HardState) error {
	payload, err := MarshalHardState(hs)
	if err != nil {
		return err
	}
	frame, err := EncodeRecord(RecordHardState, payload)
	if err != nil {
		return err
	}
	if _, err := w.curFile.Write(frame); err != nil {
		return fmt.Errorf("wal: write hardstate: %w", err)
	}
	w.curSegmentLocked().size += int64(len(frame))
	return nil
}

func (w *WAL) writeSnapshotMarkerLocked(sm SnapshotMarker) error {
	payload := MarshalSnapshotMarker(sm)
	frame, err := EncodeRecord(RecordSnapshotMarker, payload)
	if err != nil {
		return err
	}
	if _, err := w.curFile.Write(frame); err != nil {
		return fmt.Errorf("wal: write snapshot marker: %w", err)
	}
	w.curSegmentLocked().size += int64(len(frame))
	return nil
}

func (w *WAL) flushLocked() error {
	if w.opts.SyncPolicy == SyncAlways {
		start := time.Now()
		if err := w.curFile.Sync(); err != nil {
			return fmt.Errorf("wal: fsync: %w", err)
		}
		if w.opts.OnSync != nil {
			w.opts.OnSync(time.Since(start))
		}
	}
	return nil
}

func (w *WAL) awaitSync() error {
	if w.opts.SyncPolicy != SyncBatch {
		return nil
	}
	req := syncReq{done: make(chan error, 1)}
	select {
	case w.batchCh <- req:
	case <-w.stopCh:
		return errors.New("wal: closed")
	}
	return <-req.done
}

func (w *WAL) batchSyncLoop() {
	defer w.batchWg.Done()

	for {
		var first syncReq
		select {
		case first = <-w.batchCh:
		case <-w.stopCh:
			w.drainBatchWithError(errors.New("wal: closed"))
			return
		}

		waiters := []syncReq{first}
		timer := time.NewTimer(w.opts.BatchWindow)
	collect:
		for {
			select {
			case req := <-w.batchCh:
				waiters = append(waiters, req)
			case <-timer.C:
				break collect
			case <-w.stopCh:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				break collect
			}
		}

		var syncErr error
		w.mu.Lock()
		if w.curFile != nil {
			start := time.Now()
			syncErr = w.curFile.Sync()
			if syncErr == nil && w.opts.OnSync != nil {
				w.opts.OnSync(time.Since(start))
			}
		}
		w.mu.Unlock()

		for _, req := range waiters {
			req.done <- syncErr
		}
	}
}

func (w *WAL) drainBatchWithError(err error) {
	for {
		select {
		case req := <-w.batchCh:
			req.done <- err
		default:
			return
		}
	}
}

func listSegments(dir string) ([]*segment, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("wal: read dir: %w", err)
	}

	var segs []*segment
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		matches := segmentFilePattern.FindStringSubmatch(entry.Name())
		if matches == nil {
			continue
		}
		idx, perr := strconv.ParseUint(matches[1], 10, 64)
		if perr != nil {
			return nil, fmt.Errorf("wal: parse segment index %s: %w", entry.Name(), perr)
		}
		segs = append(segs, &segment{
			path:       filepath.Join(dir, entry.Name()),
			firstIndex: idx,
		})
	}

	sort.Slice(segs, func(i, j int) bool {
		return segs[i].firstIndex < segs[j].firstIndex
	})
	return segs, nil
}

func segmentPath(dir string, firstIndex uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%s%016d%s", segmentPrefix, firstIndex, segmentSuffix))
}

func createSegmentFile(path string) (*os.File, error) {
	clean := filepath.Clean(path)
	f, err := os.OpenFile(clean, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600) //nolint:gosec // clean is constructed inside validated WAL dir
	if err != nil {
		return nil, fmt.Errorf("wal: create segment %s: %w", clean, err)
	}
	return f, nil
}

func syncDir(dir string) (retErr error) {
	d, err := os.Open(filepath.Clean(dir)) //nolint:gosec // dir is validated WAL configuration path
	if err != nil {
		return fmt.Errorf("wal: open dir for fsync: %w", err)
	}
	defer func() {
		if cerr := d.Close(); cerr != nil && retErr == nil {
			retErr = fmt.Errorf("wal: close dir after fsync: %w", cerr)
		}
	}()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("wal: fsync dir: %w", err)
	}
	return nil
}
