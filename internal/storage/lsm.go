package storage

import (
	"bytes"
	"container/heap"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// LSMOptions configures a disk-backed LSMEngine instance.
type LSMOptions struct {
	Dir               string
	MemtableBytes     int64
	MaxImmutable      int
	CompactionTrigger int
	SSTableTargetSize int64
	BloomFPRate       float64
	SyncWAL           bool
	Logger            *slog.Logger
}

type tableRef struct {
	reader   *sstableReader
	refs     atomic.Int32
	obsolete atomic.Bool
}

func (tr *tableRef) retain() {
	tr.refs.Add(1)
}

func (tr *tableRef) release(logger *slog.Logger) {
	if tr.refs.Add(-1) == 0 && tr.obsolete.Load() {
		if err := tr.reader.close(); err != nil && logger != nil {
			logger.Warn("storage: close obsolete sstable failed", "file", filepath.Base(tr.reader.path), "err", err)
		}
		if err := os.Remove(tr.reader.path); err != nil && !errors.Is(err, os.ErrNotExist) && logger != nil {
			logger.Warn("storage: remove obsolete sstable failed", "file", filepath.Base(tr.reader.path), "err", err)
		}
	}
}

type lsmVersion struct {
	levels [2][]*tableRef // L0 (overlapping, newest-first in slice tail), L1 (sorted, non-overlapping)
	refs   atomic.Int32
}

func (v *lsmVersion) retain() {
	v.refs.Add(1)
	for lvl := range v.levels {
		for _, t := range v.levels[lvl] {
			t.retain()
		}
	}
}

func (v *lsmVersion) release(logger *slog.Logger) {
	for lvl := range v.levels {
		for _, t := range v.levels[lvl] {
			t.release(logger)
		}
	}
	v.refs.Add(-1)
}

// LSMEngine implements Engine atop an ordered skiplist Memtable, dedicated storage
// WAL, immutable CRC-verified SSTables with sparse indexes and Bloom filters,
// reference-counted versions for non-blocking snapshots, and background compaction.
type LSMEngine struct {
	opts    LSMOptions
	sstDir  string
	walDir  string
	logger  *slog.Logger
	writeMu sync.Mutex // serializes writers, WAL appends, and memtable rotations

	mu             sync.Mutex
	cond           *sync.Cond
	closed         bool
	active         *memtable
	imms           []*memtable
	version        *lsmVersion
	wal            *lsmWAL
	nextSeq        uint64
	publishedSeq   uint64
	nextFileNum    uint64
	nextWALNum     uint64
	lastFlushedSeq uint64
	activeSnaps    map[uint64]uint64
	nextSnapID     uint64

	compacting   bool
	flushing     bool
	pausedBg     bool
	bgTriggerCh  chan struct{}
	compactReqCh chan chan error
	stopCh       chan struct{}
	wg           sync.WaitGroup

	compactions        atomic.Uint64
	compactionBytesIn  atomic.Uint64
	compactionBytesOut atomic.Uint64
	compactionNanos    atomic.Int64
	bloomLookups       atomic.Uint64
	bloomNegatives     atomic.Uint64
	bloomFalsePos      atomic.Uint64
}

// OpenLSM opens or recovers a disk-backed LSMEngine at opts.Dir.
func OpenLSM(opts LSMOptions) (*LSMEngine, error) {
	if opts.Dir == "" {
		return nil, errors.New("storage: LSM Dir is required")
	}
	if opts.MemtableBytes <= 0 {
		opts.MemtableBytes = DefaultLSMMemtableBytes
	}
	if opts.MaxImmutable <= 0 {
		opts.MaxImmutable = DefaultLSMMaxImmutableMemtables
	}
	if opts.CompactionTrigger <= 0 {
		opts.CompactionTrigger = DefaultLSMCompactionTrigger
	}
	if opts.SSTableTargetSize <= 0 {
		opts.SSTableTargetSize = DefaultLSMSSTableTargetBytes
	}
	if opts.BloomFPRate <= 0 || opts.BloomFPRate >= 1 {
		opts.BloomFPRate = DefaultBloomFPRate
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}

	sstDir := filepath.Join(opts.Dir, "sst")
	walDir := filepath.Join(opts.Dir, "wal")
	if err := os.MkdirAll(sstDir, 0o750); err != nil {
		return nil, fmt.Errorf("storage: create sst dir: %w", err)
	}
	if err := os.MkdirAll(walDir, 0o750); err != nil {
		return nil, fmt.Errorf("storage: create wal dir: %w", err)
	}

	mf, hasManifest, err := loadManifest(opts.Dir)
	if err != nil {
		return nil, err
	}

	// Verify and open all manifested SSTables before accepting traffic.
	manifestedIDs := make(map[uint64]struct{}, len(mf.Tables))
	ver := &lsmVersion{}
	maxSSTSeq := mf.LastFlushedSeq
	maxSSTID := uint64(0)
	var cleanupReaders []*tableRef
	closeCleanup := func() {
		for _, tr := range cleanupReaders {
			if cerr := tr.reader.close(); cerr != nil {
				opts.Logger.Warn("storage: close sstable during open cleanup failed", "err", cerr)
			}
		}
	}

	for _, meta := range mf.Tables {
		sstPath := filepath.Join(sstDir, fmt.Sprintf("sst-%016d.sst", meta.ID))
		r, oerr := openSSTable(sstPath, meta)
		if oerr != nil {
			closeCleanup()
			return nil, fmt.Errorf("storage: open manifested sstable %d: %w", meta.ID, oerr)
		}
		if r.meta.MaxSeq > maxSSTSeq {
			maxSSTSeq = r.meta.MaxSeq
		}
		if meta.ID > maxSSTID {
			maxSSTID = meta.ID
		}
		manifestedIDs[meta.ID] = struct{}{}
		tr := &tableRef{reader: r}
		cleanupReaders = append(cleanupReaders, tr)
		lvl := meta.Level
		if lvl < 0 || lvl > 1 {
			lvl = 1
		}
		ver.levels[lvl] = append(ver.levels[lvl], tr)
	}
	sort.Slice(ver.levels[0], func(i, j int) bool {
		return ver.levels[0][i].reader.meta.ID < ver.levels[0][j].reader.meta.ID
	})
	sort.Slice(ver.levels[1], func(i, j int) bool {
		return bytes.Compare(ver.levels[1][i].reader.meta.MinKey, ver.levels[1][j].reader.meta.MinKey) < 0
	})
	ver.retain()

	// Remove orphaned .tmp or unmanifested SSTables left behind by interrupted flushes/compactions.
	cleanOrphanSSTFiles(sstDir, manifestedIDs, opts.Logger)

	w, walBatches, maxWALNum, werr := openLSMWAL(walDir, mf.NextWALNum, opts.SyncWAL, opts.Logger)
	if werr != nil {
		ver.release(opts.Logger)
		return nil, werr
	}

	activeWALNum := w.curNum
	nextWALNum := max(mf.NextWALNum, maxWALNum+1)
	nextFileNum := max(mf.NextFileNum, maxSSTID+1)
	if nextFileNum == 0 {
		nextFileNum = 1
	}

	active := newMemtable(activeWALNum, uint64(time.Now().UnixNano()))
	var imms []*memtable
	maxSeq := maxSSTSeq
	for _, b := range walBatches {
		if len(b.entries) == 0 {
			continue
		}
		var unapplied []internalEntry
		for _, entry := range b.entries {
			if entry.seq > maxSeq {
				maxSeq = entry.seq
			}
			if entry.seq > mf.LastFlushedSeq {
				unapplied = append(unapplied, entry)
			}
		}
		if len(unapplied) == 0 {
			continue
		}
		if b.walNum == activeWALNum {
			active.insertBatch(unapplied)
		} else {
			var target *memtable
			for _, imm := range imms {
				if imm.walNum == b.walNum {
					target = imm
					break
				}
			}
			if target == nil {
				target = newMemtable(b.walNum, b.walNum)
				imms = append(imms, target)
			}
			target.insertBatch(unapplied)
		}
	}

	if !hasManifest {
		if merr := saveManifest(opts.Dir, manifestState{
			NextFileNum:    nextFileNum,
			NextWALNum:     nextWALNum,
			LastFlushedSeq: mf.LastFlushedSeq,
			OldestLiveWAL:  activeWALNum,
		}); merr != nil {
			ver.release(opts.Logger)
			return nil, errors.Join(merr, w.close())
		}
	}

	e := &LSMEngine{
		opts:           opts,
		sstDir:         sstDir,
		walDir:         walDir,
		logger:         opts.Logger,
		active:         active,
		imms:           imms,
		version:        ver,
		wal:            w,
		nextSeq:        maxSeq,
		publishedSeq:   maxSeq,
		nextFileNum:    nextFileNum,
		nextWALNum:     nextWALNum,
		lastFlushedSeq: mf.LastFlushedSeq,
		activeSnaps:    make(map[uint64]uint64),
		bgTriggerCh:    make(chan struct{}, 1),
		compactReqCh:   make(chan chan error, 8),
		stopCh:         make(chan struct{}),
	}
	e.cond = sync.NewCond(&e.mu)

	e.wg.Add(1)
	go e.backgroundLoop()
	if len(e.imms) > 0 || len(ver.levels[0]) >= opts.CompactionTrigger {
		e.signalBackground()
	}

	return e, nil
}

// Put writes key -> value to the user namespace.
func (e *LSMEngine) Put(key string, value []byte) error {
	if key == "" {
		return ErrInvalidKey
	}
	return e.ApplyBatch([]WriteOp{{Key: key, Value: value}})
}

// Delete deletes key from the user namespace.
func (e *LSMEngine) Delete(key string) error {
	if key == "" {
		return ErrInvalidKey
	}
	return e.ApplyBatch([]WriteOp{{Key: key, Delete: true}})
}

// Get retrieves key from the user namespace.
func (e *LSMEngine) Get(key string) ([]byte, bool, error) {
	if key == "" {
		return nil, false, ErrInvalidKey
	}
	return e.getRaw(encodeRawKey(false, key))
}

// GetSystem retrieves key from the internal system namespace.
func (e *LSMEngine) GetSystem(key string) ([]byte, bool, error) {
	if key == "" {
		return nil, false, ErrInvalidKey
	}
	return e.getRaw(encodeRawKey(true, key))
}

// ApplyBatch persists and applies all ops atomically at one logical visibility point.
func (e *LSMEngine) ApplyBatch(ops []WriteOp) error {
	if len(ops) == 0 {
		return nil
	}
	for _, op := range ops {
		if op.Key == "" {
			return ErrInvalidKey
		}
	}

	e.writeMu.Lock()
	defer e.writeMu.Unlock()

	e.mu.Lock()
	for !e.closed && len(e.imms) >= e.opts.MaxImmutable {
		e.signalBackground()
		e.cond.Wait()
	}
	if e.closed {
		e.mu.Unlock()
		return ErrClosed
	}

	entries := make([]internalEntry, len(ops))
	for i, op := range ops {
		e.nextSeq++
		kind := entryKindValue
		val := cloneBytes(op.Value)
		if op.Delete {
			kind = entryKindDelete
			val = nil
		}
		entries[i] = internalEntry{
			rawKey: encodeRawKey(op.System, op.Key),
			seq:    e.nextSeq,
			kind:   kind,
			value:  val,
		}
	}
	batchEndSeq := e.nextSeq
	active := e.active
	e.mu.Unlock()

	if err := e.wal.appendBatch(entries); err != nil {
		return err
	}
	active.insertBatch(entries)

	e.mu.Lock()
	e.publishedSeq = batchEndSeq
	approxBytes, _ := e.active.stats()
	shouldRotate := approxBytes >= e.opts.MemtableBytes
	if shouldRotate {
		if err := e.rotateMemtableLocked(); err != nil {
			e.mu.Unlock()
			return err
		}
		e.signalBackground()
	}
	e.mu.Unlock()
	return nil
}

func (e *LSMEngine) rotateMemtableLocked() error {
	if approxBytes, _ := e.active.stats(); approxBytes == 0 {
		return nil
	}
	newWALNum := e.nextWALNum
	e.nextWALNum++
	if err := e.wal.rotate(newWALNum); err != nil {
		return err
	}
	old := e.active
	e.imms = append(e.imms, old)
	e.active = newMemtable(newWALNum, newWALNum^uint64(time.Now().UnixNano()))
	return nil
}

func (e *LSMEngine) getRaw(rawKey []byte) ([]byte, bool, error) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, false, ErrClosed
	}
	readSeq := e.publishedSeq
	active := e.active
	imms := append([]*memtable(nil), e.imms...)
	ver := e.version
	ver.retain()
	e.mu.Unlock()
	defer ver.release(e.logger)

	return e.lookupAcrossState(rawKey, readSeq, active, imms, ver)
}

func (e *LSMEngine) lookupAcrossState(rawKey []byte, readSeq uint64, active *memtable, imms []*memtable, ver *lsmVersion) ([]byte, bool, error) {
	if active != nil {
		if ent, ok := active.get(rawKey, readSeq); ok {
			if ent.kind == entryKindDelete {
				return nil, false, nil
			}
			return cloneBytes(ent.value), true, nil
		}
	}
	for i := len(imms) - 1; i >= 0; i-- {
		if ent, ok := imms[i].get(rawKey, readSeq); ok {
			if ent.kind == entryKindDelete {
				return nil, false, nil
			}
			return cloneBytes(ent.value), true, nil
		}
	}

	onBloom := func(mayContain, found bool) {
		e.bloomLookups.Add(1)
		if !mayContain {
			e.bloomNegatives.Add(1)
		} else if !found {
			e.bloomFalsePos.Add(1)
		}
	}

	// L0 tables may have overlapping ranges; scan newest-to-oldest (tail to head).
	for i := len(ver.levels[0]) - 1; i >= 0; i-- {
		ent, ok, err := ver.levels[0][i].reader.get(rawKey, readSeq, onBloom)
		if err != nil {
			return nil, false, err
		}
		if ok {
			if ent.kind == entryKindDelete {
				return nil, false, nil
			}
			return cloneBytes(ent.value), true, nil
		}
	}

	// L1 tables are sorted and non-overlapping; binary search by MaxKey >= rawKey.
	l1 := ver.levels[1]
	idx := sort.Search(len(l1), func(i int) bool {
		return bytes.Compare(l1[i].reader.meta.MaxKey, rawKey) >= 0
	})
	if idx < len(l1) && bytes.Compare(l1[idx].reader.meta.MinKey, rawKey) <= 0 {
		ent, ok, err := l1[idx].reader.get(rawKey, readSeq, onBloom)
		if err != nil {
			return nil, false, err
		}
		if ok {
			if ent.kind == entryKindDelete {
				return nil, false, nil
			}
			return cloneBytes(ent.value), true, nil
		}
	}
	return nil, false, nil
}

// Scan returns sorted user entries in [start, end) up to limit.
func (e *LSMEngine) Scan(start, end string, limit int) ([]KVPair, error) {
	res, err := e.ScanOpts(ScanOptions{Start: start, End: end, Limit: limit})
	if err != nil {
		return nil, err
	}
	return res.Items, nil
}

// ScanOpts executes an ordered range, prefix, reverse, or paginated scan.
func (e *LSMEngine) ScanOpts(opts ScanOptions) (res ScanResult, retErr error) {
	snap, err := e.Snapshot()
	if err != nil {
		return ScanResult{}, err
	}
	defer func() {
		retErr = errors.Join(retErr, snap.Release())
	}()
	return ScanSnapshotWithOpts(snap, opts)
}

// ScanSystem returns all system entries whose key starts with prefix.
func (e *LSMEngine) ScanSystem(prefix string) (out []KVPair, retErr error) {
	snap, err := e.Snapshot()
	if err != nil {
		return nil, err
	}
	defer func() {
		retErr = errors.Join(retErr, snap.Release())
	}()
	it, err := snap.NewSystemIterator(prefix)
	if err != nil {
		return nil, err
	}
	defer func() {
		retErr = errors.Join(retErr, it.Close())
	}()
	for it.Next() {
		out = append(out, KVPair{Key: it.Key(), Value: it.Value()})
	}
	return out, it.Err()
}

// ReplaceAll atomically replaces all user and system entries inside LSMEngine
// (used when applying InstallSnapshot or --restore).
func (e *LSMEngine) ReplaceAll(userEntries, systemEntries []KVPair) error {
	e.writeMu.Lock()
	defer e.writeMu.Unlock()

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return ErrClosed
	}
	// Drain any active flush/compaction and pause background maintenance cleanly.
	e.pausedBg = true
	for e.flushing || e.compacting {
		e.cond.Wait()
	}
	defer func() {
		e.mu.Lock()
		e.pausedBg = false
		e.cond.Broadcast()
		e.mu.Unlock()
	}()
	if e.closed {
		e.mu.Unlock()
		return ErrClosed
	}

	e.nextSeq++
	baseSeq := e.nextSeq

	total := make([]internalEntry, 0, len(userEntries)+len(systemEntries))
	for _, kv := range systemEntries {
		total = append(total, internalEntry{
			rawKey: encodeRawKey(true, kv.Key),
			seq:    baseSeq,
			kind:   entryKindValue,
			value:  cloneBytes(kv.Value),
		})
	}
	for _, kv := range userEntries {
		total = append(total, internalEntry{
			rawKey: encodeRawKey(false, kv.Key),
			seq:    baseSeq,
			kind:   entryKindValue,
			value:  cloneBytes(kv.Value),
		})
	}
	sort.Slice(total, func(i, j int) bool {
		return compareInternal(total[i].rawKey, total[i].seq, total[j].rawKey, total[j].seq) < 0
	})

	newVer := &lsmVersion{}
	var newFileID uint64
	if len(total) > 0 {
		newFileID = e.nextFileNum
		e.nextFileNum++
		sstDir := e.sstDir
		fpRate := e.opts.BloomFPRate
		e.mu.Unlock()

		reader, berr := buildSSTable(sstDir, newFileID, 1, total, fpRate)
		if berr != nil {
			return berr
		}

		e.mu.Lock()
		newVer.levels[1] = []*tableRef{{reader: reader}}
	}

	newWALNum := e.nextWALNum
	e.nextWALNum++
	if err := e.wal.rotate(newWALNum); err != nil {
		e.mu.Unlock()
		if len(newVer.levels[1]) > 0 {
			newVer.levels[1][0].obsolete.Store(true)
			newVer.levels[1][0].release(e.logger)
		}
		return err
	}

	manifestTables := make([]sstableMeta, 0, len(newVer.levels[1]))
	for _, t := range newVer.levels[1] {
		manifestTables = append(manifestTables, t.reader.meta)
	}
	if err := saveManifest(e.opts.Dir, manifestState{
		NextFileNum:    e.nextFileNum,
		NextWALNum:     e.nextWALNum,
		LastFlushedSeq: baseSeq,
		OldestLiveWAL:  newWALNum,
		Tables:         manifestTables,
	}); err != nil {
		e.mu.Unlock()
		return err
	}

	oldVer := e.version
	for lvl := range oldVer.levels {
		for _, t := range oldVer.levels[lvl] {
			t.obsolete.Store(true)
		}
	}
	newVer.retain()
	e.version = newVer
	e.active = newMemtable(newWALNum, newWALNum)
	e.imms = nil
	e.lastFlushedSeq = baseSeq
	e.publishedSeq = baseSeq
	e.mu.Unlock()

	oldVer.release(e.logger)
	if err := e.wal.deleteBefore(newWALNum); err != nil {
		e.logger.Warn("storage: cleanup old lsm wal failed after replace", "err", err)
	}
	return nil
}

// Snapshot seals any non-empty active memtable under writeMu->mu or pins an immutable
// point-in-time MVCC view (seq <= snapSeq) so concurrent writers and compactions do
// not stall background snapshot iteration.
func (e *LSMEngine) Snapshot() (StorageSnapshot, error) {
	e.writeMu.Lock()
	defer e.writeMu.Unlock()

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, ErrClosed
	}
	// Seal active memtable if non-empty so concurrent writes use a fresh memtable
	// and snapshot readers iterate strictly immutable data without locks.
	if approxBytes, _ := e.active.stats(); approxBytes > 0 {
		if err := e.rotateMemtableLocked(); err != nil {
			return nil, err
		}
	}
	snapSeq := e.publishedSeq
	e.nextSnapID++
	snapID := e.nextSnapID
	e.activeSnaps[snapID] = snapSeq

	imms := append([]*memtable(nil), e.imms...)
	ver := e.version
	ver.retain()

	return &lsmSnapshot{
		engine: e,
		id:     snapID,
		seq:    snapSeq,
		imms:   imms,
		ver:    ver,
	}, nil
}

// Compact flushes pending immutable memtables and merges L0 into L1.
func (e *LSMEngine) Compact() error {
	e.writeMu.Lock()
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		e.writeMu.Unlock()
		return ErrClosed
	}
	if approxBytes, _ := e.active.stats(); approxBytes > 0 {
		if err := e.rotateMemtableLocked(); err != nil {
			e.mu.Unlock()
			e.writeMu.Unlock()
			return err
		}
	}
	e.mu.Unlock()
	e.writeMu.Unlock()

	done := make(chan error, 1)
	select {
	case e.compactReqCh <- done:
	case <-e.stopCh:
		return ErrClosed
	}
	select {
	case err := <-done:
		return err
	case <-e.stopCh:
		return ErrClosed
	}
}

// Stats returns current LSMEngine telemetry.
func (e *LSMEngine) Stats() EngineStats {
	e.mu.Lock()
	var memBytes int64
	if e.active != nil {
		memBytes, _ = e.active.stats()
	}
	immCount := len(e.imms)
	ver := e.version
	if ver != nil {
		ver.retain()
	}
	e.mu.Unlock()

	var l0, l1 int
	var diskBytes int64
	var keysApprox uint64
	if ver != nil {
		l0 = len(ver.levels[0])
		l1 = len(ver.levels[1])
		for lvl := range ver.levels {
			for _, tr := range ver.levels[lvl] {
				diskBytes += tr.reader.meta.SizeBytes
				keysApprox += tr.reader.meta.EntryCount
			}
		}
		ver.release(e.logger)
	}
	walBytes := e.wal.totalBytes()

	return EngineStats{
		Engine:             "lsm",
		KeysApprox:         keysApprox,
		MemtableBytes:      memBytes,
		ImmutableMemtables: immCount,
		SSTableCount:       l0 + l1,
		Level0Tables:       l0,
		Level1Tables:       l1,
		DiskBytes:          diskBytes + walBytes,
		WALBytes:           walBytes,
		Compactions:        e.compactions.Load(),
		CompactionBytesIn:  e.compactionBytesIn.Load(),
		CompactionBytesOut: e.compactionBytesOut.Load(),
		CompactionNanos:    e.compactionNanos.Load(),
		BloomLookups:       e.bloomLookups.Load(),
		BloomNegatives:     e.bloomNegatives.Load(),
		BloomFalsePos:      e.bloomFalsePos.Load(),
	}
}

// Close stops background flush/compaction workers cleanly and closes all WAL
// and SSTable file descriptors.
func (e *LSMEngine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	e.cond.Broadcast()
	e.mu.Unlock()

	close(e.stopCh)
	e.wg.Wait()

	e.mu.Lock()
	ver := e.version
	e.version = nil
	e.mu.Unlock()

	if ver != nil {
		for lvl := range ver.levels {
			for _, tr := range ver.levels[lvl] {
				if cerr := tr.reader.close(); cerr != nil && e.logger != nil {
					e.logger.Warn("storage: close sstable failed during engine Close", "err", cerr)
				}
			}
		}
		ver.release(e.logger)
	}
	return e.wal.close()
}

func (e *LSMEngine) signalBackground() {
	select {
	case e.bgTriggerCh <- struct{}{}:
	default:
	}
}

func (e *LSMEngine) backgroundLoop() {
	defer e.wg.Done()
	for {
		if err := e.runPendingMaintenance(false); err != nil {
			e.logger.Error("storage: lsm background flush/compaction failed", "err", err)
		}
		select {
		case <-e.stopCh:
			return
		case <-e.bgTriggerCh:
		case done := <-e.compactReqCh:
			err := e.runPendingMaintenance(true)
			done <- err
		}
	}
}

func (e *LSMEngine) runPendingMaintenance(forceCompact bool) error {
	for {
		e.mu.Lock()
		for !e.closed && e.pausedBg {
			e.cond.Wait()
		}
		if e.closed {
			e.mu.Unlock()
			return nil
		}
		hasImm := len(e.imms) > 0
		needCompact := len(e.version.levels[0]) >= e.opts.CompactionTrigger || (forceCompact && (len(e.version.levels[0]) > 0 || len(e.version.levels[1]) > 1))
		if !hasImm && !needCompact {
			e.mu.Unlock()
			return nil
		}
		e.mu.Unlock()

		if hasImm {
			if err := e.flushOldestImmutable(); err != nil {
				return err
			}
			continue
		}
		if needCompact {
			if err := e.compactL0ToL1(); err != nil {
				return err
			}
			forceCompact = false
		}
	}
}

func (e *LSMEngine) flushOldestImmutable() error {
	e.mu.Lock()
	if e.closed || len(e.imms) == 0 {
		e.mu.Unlock()
		return nil
	}
	e.flushing = true
	imm := e.imms[0]
	fileID := e.nextFileNum
	e.nextFileNum++
	e.mu.Unlock()

	defer func() {
		e.mu.Lock()
		e.flushing = false
		e.cond.Broadcast()
		e.mu.Unlock()
	}()

	entries := imm.allEntries()
	var tr *tableRef
	if len(entries) > 0 {
		reader, err := buildSSTable(e.sstDir, fileID, 0, entries, e.opts.BloomFPRate)
		if err != nil {
			return err
		}
		tr = &tableRef{reader: reader}
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		if tr != nil {
			if cerr := tr.reader.close(); cerr != nil && e.logger != nil {
				e.logger.Warn("storage: close flushed sstable after Close failed", "err", cerr)
			}
			if rerr := os.Remove(tr.reader.path); rerr != nil && !errors.Is(rerr, os.ErrNotExist) && e.logger != nil {
				e.logger.Warn("storage: remove flushed sstable after Close failed", "err", rerr)
			}
		}
		return nil
	}

	oldVer := e.version
	newVer := &lsmVersion{}
	newVer.levels[0] = append(newVer.levels[0], oldVer.levels[0]...)
	if tr != nil {
		newVer.levels[0] = append(newVer.levels[0], tr)
	}
	newVer.levels[1] = append(newVer.levels[1], oldVer.levels[1]...)

	_, immMaxSeq := imm.stats()
	newLastFlushed := max(e.lastFlushedSeq, immMaxSeq)

	// Oldest remaining WAL is either next immutable memtable's WAL or current active WAL.
	oldestLiveWAL := e.active.walNum
	if len(e.imms) > 1 {
		oldestLiveWAL = e.imms[1].walNum
	}

	if err := saveManifest(e.opts.Dir, manifestState{
		NextFileNum:    e.nextFileNum,
		NextWALNum:     e.nextWALNum,
		LastFlushedSeq: newLastFlushed,
		OldestLiveWAL:  oldestLiveWAL,
		Tables:         collectManifestTables(newVer),
	}); err != nil {
		e.mu.Unlock()
		return err
	}

	newVer.retain()
	e.version = newVer
	e.imms = e.imms[1:]
	e.lastFlushedSeq = newLastFlushed
	e.cond.Broadcast()
	e.mu.Unlock()

	oldVer.release(e.logger)
	if err := e.wal.deleteBefore(oldestLiveWAL); err != nil {
		e.logger.Warn("storage: delete flushed lsm wal failed", "err", err)
	}
	return nil
}

func (e *LSMEngine) compactL0ToL1() error {
	start := time.Now()

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	ver := e.version
	if len(ver.levels[0]) == 0 && len(ver.levels[1]) <= 1 {
		e.mu.Unlock()
		return nil
	}
	e.compacting = true
	ver.retain()
	minSnapSeq := e.minActiveSnapSeqLocked()
	l0Tables := append([]*tableRef(nil), ver.levels[0]...)
	l1Tables := append([]*tableRef(nil), ver.levels[1]...)
	e.mu.Unlock()

	defer func() {
		ver.release(e.logger)
		e.mu.Lock()
		e.compacting = false
		e.cond.Broadcast()
		e.mu.Unlock()
	}()

	var bytesIn uint64
	sources := make([]internalSourceIter, 0, len(l0Tables)+len(l1Tables))
	for _, t := range l0Tables {
		bytesIn += uint64(max(0, t.reader.meta.SizeBytes))
		sources = append(sources, t.reader.newIter(nil, nil, ^uint64(0), false))
	}
	for _, t := range l1Tables {
		bytesIn += uint64(max(0, t.reader.meta.SizeBytes))
		sources = append(sources, t.reader.newIter(nil, nil, ^uint64(0), false))
	}

	merged, merr := mergeEntriesForCompaction(sources, minSnapSeq)
	if merr != nil {
		return merr
	}

	// Partition compacted output into non-overlapping sorted L1 SSTables.
	var newL1 []*tableRef
	var bytesOut uint64
	for pos := 0; pos < len(merged); {
		end := pos
		var approx int64
		for end < len(merged) {
			entryBytes := int64(len(merged[end].rawKey) + len(merged[end].value) + 24)
			if end > pos && approx+entryBytes > e.opts.SSTableTargetSize && !bytes.Equal(merged[end].rawKey, merged[end-1].rawKey) {
				break
			}
			approx += entryBytes
			end++
		}
		e.mu.Lock()
		fileID := e.nextFileNum
		e.nextFileNum++
		e.mu.Unlock()

		reader, berr := buildSSTable(e.sstDir, fileID, 1, merged[pos:end], e.opts.BloomFPRate)
		if berr != nil {
			for _, created := range newL1 {
				if cerr := created.reader.close(); cerr != nil && e.logger != nil {
					e.logger.Warn("storage: close partial compaction sstable failed", "err", cerr)
				}
				if rerr := os.Remove(created.reader.path); rerr != nil && !errors.Is(rerr, os.ErrNotExist) && e.logger != nil {
					e.logger.Warn("storage: remove partial compaction sstable failed", "err", rerr)
				}
			}
			return berr
		}
		bytesOut += uint64(max(0, reader.meta.SizeBytes))
		newL1 = append(newL1, &tableRef{reader: reader})
		pos = end
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		for _, created := range newL1 {
			if cerr := created.reader.close(); cerr != nil && e.logger != nil {
				e.logger.Warn("storage: close compaction sstable after Close failed", "err", cerr)
			}
			if rerr := os.Remove(created.reader.path); rerr != nil && !errors.Is(rerr, os.ErrNotExist) && e.logger != nil {
				e.logger.Warn("storage: remove compaction sstable after Close failed", "err", rerr)
			}
		}
		return nil
	}

	// Preserve any L0 tables flushed concurrently while compaction ran.
	curVer := e.version
	compactedIDs := make(map[uint64]struct{}, len(l0Tables))
	for _, t := range l0Tables {
		compactedIDs[t.reader.meta.ID] = struct{}{}
	}
	nextVer := &lsmVersion{}
	for _, t := range curVer.levels[0] {
		if _, ok := compactedIDs[t.reader.meta.ID]; !ok {
			nextVer.levels[0] = append(nextVer.levels[0], t)
		}
	}
	nextVer.levels[1] = append(nextVer.levels[1], newL1...)

	oldestLiveWAL := e.active.walNum
	if len(e.imms) > 0 {
		oldestLiveWAL = e.imms[0].walNum
	}
	if err := saveManifest(e.opts.Dir, manifestState{
		NextFileNum:    e.nextFileNum,
		NextWALNum:     e.nextWALNum,
		LastFlushedSeq: e.lastFlushedSeq,
		OldestLiveWAL:  oldestLiveWAL,
		Tables:         collectManifestTables(nextVer),
	}); err != nil {
		e.mu.Unlock()
		return err
	}

	// Mark superseded SSTables obsolete; tableRef.release will unlink once refs reach 0.
	for _, t := range l0Tables {
		t.obsolete.Store(true)
	}
	for _, t := range l1Tables {
		t.obsolete.Store(true)
	}

	nextVer.retain()
	e.version = nextVer
	e.mu.Unlock()

	curVer.release(e.logger)

	e.compactions.Add(1)
	e.compactionBytesIn.Add(bytesIn)
	e.compactionBytesOut.Add(bytesOut)
	e.compactionNanos.Add(time.Since(start).Nanoseconds())
	return nil
}

func (e *LSMEngine) minActiveSnapSeqLocked() uint64 {
	minSeq := e.publishedSeq
	for _, s := range e.activeSnaps {
		if s < minSeq {
			minSeq = s
		}
	}
	return minSeq
}

func collectManifestTables(ver *lsmVersion) []sstableMeta {
	var out []sstableMeta
	for lvl := range ver.levels {
		for _, tr := range ver.levels[lvl] {
			out = append(out, tr.reader.meta)
		}
	}
	return out
}

func cleanOrphanSSTFiles(sstDir string, keep map[uint64]struct{}, logger *slog.Logger) {
	entries, err := os.ReadDir(sstDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			if remErr := os.Remove(filepath.Join(sstDir, name)); remErr != nil && !errors.Is(remErr, os.ErrNotExist) && logger != nil {
				logger.Warn("storage: remove orphan tmp sstable failed", "file", name, "err", remErr)
			}
			continue
		}
		var id uint64
		if n, perr := fmt.Sscanf(name, "sst-%d.sst", &id); perr == nil && n == 1 {
			if _, ok := keep[id]; !ok {
				logger.Warn("storage: removing orphaned unmanifested sstable", "file", name)
				if remErr := os.Remove(filepath.Join(sstDir, name)); remErr != nil && !errors.Is(remErr, os.ErrNotExist) {
					logger.Warn("storage: remove orphan unmanifested sstable failed", "file", name, "err", remErr)
				}
			}
		}
	}
}

func mergeEntriesForCompaction(sources []internalSourceIter, minSnapSeq uint64) (out []internalEntry, retErr error) {
	defer func() {
		for _, s := range sources {
			if cerr := s.Close(); cerr != nil {
				retErr = errors.Join(retErr, cerr)
			}
		}
	}()

	h := &compactionHeap{}
	heap.Init(h)
	for _, src := range sources {
		if src.Next() {
			heap.Push(h, mergeHeapItem{iter: src, entry: src.Entry()})
		} else if err := src.Err(); err != nil {
			return nil, err
		}
	}

	var curKey []byte
	keptBelowSnap := false

	for h.Len() > 0 {
		item, ok := heap.Pop(h).(mergeHeapItem)
		if !ok {
			continue
		}
		ent := item.entry
		if item.iter.Next() {
			heap.Push(h, mergeHeapItem{iter: item.iter, entry: item.iter.Entry()})
		} else if err := item.iter.Err(); err != nil {
			return nil, err
		}

		if curKey == nil || !bytes.Equal(curKey, ent.rawKey) {
			curKey = cloneBytesOrNil(ent.rawKey)
			keptBelowSnap = false
		}

		if ent.seq > minSnapSeq {
			// Still visible to readers / newer than oldest active snapshot.
			out = append(out, internalEntry{
				rawKey: cloneBytesOrNil(ent.rawKey),
				seq:    ent.seq,
				kind:   ent.kind,
				value:  cloneBytesOrNil(ent.value),
			})
			continue
		}
		if keptBelowSnap {
			// Superseded by a newer entry <= minSnapSeq.
			continue
		}
		keptBelowSnap = true
		if ent.kind == entryKindDelete {
			// Bottommost compaction (all L0+L1 included): tombstones <= minSnapSeq
			// have no deeper levels to shadow, so reclaim space safely.
			continue
		}
		out = append(out, internalEntry{
			rawKey: cloneBytesOrNil(ent.rawKey),
			seq:    ent.seq,
			kind:   ent.kind,
			value:  cloneBytesOrNil(ent.value),
		})
	}
	return out, nil
}

type lsmSnapshot struct {
	engine   *LSMEngine
	id       uint64
	seq      uint64
	imms     []*memtable
	ver      *lsmVersion
	mu       sync.Mutex
	released bool
}

func (s *lsmSnapshot) Get(key string) ([]byte, bool, error) {
	if key == "" {
		return nil, false, ErrInvalidKey
	}
	return s.getRaw(encodeRawKey(false, key))
}

func (s *lsmSnapshot) GetSystem(key string) ([]byte, bool, error) {
	if key == "" {
		return nil, false, ErrInvalidKey
	}
	return s.getRaw(encodeRawKey(true, key))
}

func (s *lsmSnapshot) getRaw(rawKey []byte) ([]byte, bool, error) {
	s.mu.Lock()
	released := s.released
	s.mu.Unlock()
	if released {
		return nil, false, ErrClosed
	}
	return s.engine.lookupAcrossState(rawKey, s.seq, nil, s.imms, s.ver)
}

func (s *lsmSnapshot) Scan(start, end string, limit int) ([]KVPair, error) {
	res, err := ScanSnapshotWithOpts(s, ScanOptions{Start: start, End: end, Limit: limit})
	if err != nil {
		return nil, err
	}
	return res.Items, nil
}

func (s *lsmSnapshot) NewIterator(start, end string, reverse bool) (Iterator, error) {
	return s.newNamespaceIter(false, start, end, reverse)
}

func (s *lsmSnapshot) NewSystemIterator(prefix string) (Iterator, error) {
	return s.newNamespaceIter(true, prefix, PrefixEnd(prefix), false)
}

func (s *lsmSnapshot) newNamespaceIter(system bool, start, end string, reverse bool) (Iterator, error) {
	s.mu.Lock()
	released := s.released
	s.mu.Unlock()
	if released {
		return nil, ErrClosed
	}

	startRaw := encodeRawKey(system, start)
	var endRaw []byte
	if end != "" {
		endRaw = encodeRawKey(system, end)
	} else if system {
		endRaw = []byte{nsUser}
	}

	sources := make([]internalSourceIter, 0, len(s.imms)+len(s.ver.levels[0])+len(s.ver.levels[1]))
	for i := len(s.imms) - 1; i >= 0; i-- {
		sources = append(sources, s.imms[i].newIter(startRaw, endRaw, s.seq, reverse))
	}
	for i := len(s.ver.levels[0]) - 1; i >= 0; i-- {
		sources = append(sources, s.ver.levels[0][i].reader.newIter(startRaw, endRaw, s.seq, reverse))
	}
	for _, tr := range s.ver.levels[1] {
		r := tr.reader
		if len(r.meta.MaxKey) > 0 && bytes.Compare(r.meta.MaxKey, startRaw) < 0 {
			continue
		}
		if len(endRaw) > 0 && len(r.meta.MinKey) > 0 && bytes.Compare(r.meta.MinKey, endRaw) >= 0 {
			continue
		}
		sources = append(sources, r.newIter(startRaw, endRaw, s.seq, reverse))
	}
	return newMergingIterator(sources, reverse), nil
}

func (s *lsmSnapshot) Release() error {
	s.mu.Lock()
	if s.released {
		s.mu.Unlock()
		return nil
	}
	s.released = true
	s.mu.Unlock()

	s.ver.release(s.engine.logger)
	s.engine.mu.Lock()
	delete(s.engine.activeSnaps, s.id)
	s.engine.mu.Unlock()
	return nil
}

type mergeHeapItem struct {
	iter  internalSourceIter
	entry internalEntry
}

type compactionHeap []mergeHeapItem

func (h compactionHeap) Len() int { return len(h) }
func (h compactionHeap) Less(i, j int) bool {
	return compareInternal(h[i].entry.rawKey, h[i].entry.seq, h[j].entry.rawKey, h[j].entry.seq) < 0
}
func (h compactionHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *compactionHeap) Push(x any) {
	if item, ok := x.(mergeHeapItem); ok {
		*h = append(*h, item)
	}
}

func (h *compactionHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type reverseMergeHeap []mergeHeapItem

func (h reverseMergeHeap) Len() int { return len(h) }
func (h reverseMergeHeap) Less(i, j int) bool {
	if cmp := bytes.Compare(h[i].entry.rawKey, h[j].entry.rawKey); cmp != 0 {
		return cmp > 0
	}
	return h[i].entry.seq > h[j].entry.seq
}
func (h reverseMergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *reverseMergeHeap) Push(x any) {
	if item, ok := x.(mergeHeapItem); ok {
		*h = append(*h, item)
	}
}

func (h *reverseMergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type mergingIterator struct {
	sources []internalSourceIter
	reverse bool
	fwdHeap compactionHeap
	revHeap reverseMergeHeap
	inited  bool
	lastKey []byte
	curKey  string
	curVal  []byte
	err     error
	closed  bool
}

func newMergingIterator(sources []internalSourceIter, reverse bool) *mergingIterator {
	return &mergingIterator{
		sources: sources,
		reverse: reverse,
	}
}

func (it *mergingIterator) init() {
	it.inited = true
	for _, src := range it.sources {
		if src.Next() {
			item := mergeHeapItem{iter: src, entry: src.Entry()}
			if it.reverse {
				heap.Push(&it.revHeap, item)
			} else {
				heap.Push(&it.fwdHeap, item)
			}
		} else if err := src.Err(); err != nil {
			it.err = err
			return
		}
	}
}

func (it *mergingIterator) Next() bool {
	if it.closed || it.err != nil {
		return false
	}
	if !it.inited {
		it.init()
		if it.err != nil {
			return false
		}
	}

	for {
		var item mergeHeapItem
		if it.reverse {
			if it.revHeap.Len() == 0 {
				return false
			}
			popped, ok := heap.Pop(&it.revHeap).(mergeHeapItem)
			if !ok {
				return false
			}
			item = popped
		} else {
			if it.fwdHeap.Len() == 0 {
				return false
			}
			popped, ok := heap.Pop(&it.fwdHeap).(mergeHeapItem)
			if !ok {
				return false
			}
			item = popped
		}

		ent := item.entry
		if item.iter.Next() {
			nextItem := mergeHeapItem{iter: item.iter, entry: item.iter.Entry()}
			if it.reverse {
				heap.Push(&it.revHeap, nextItem)
			} else {
				heap.Push(&it.fwdHeap, nextItem)
			}
		} else if err := item.iter.Err(); err != nil {
			it.err = err
			return false
		}

		if it.lastKey != nil && bytes.Equal(it.lastKey, ent.rawKey) {
			continue
		}
		it.lastKey = cloneBytesOrNil(ent.rawKey)
		if ent.kind == entryKindDelete {
			continue
		}
		_, key := decodeRawKey(ent.rawKey)
		it.curKey = key
		it.curVal = cloneBytes(ent.value)
		return true
	}
}

func (it *mergingIterator) Key() string   { return it.curKey }
func (it *mergingIterator) Value() []byte { return cloneBytes(it.curVal) }
func (it *mergingIterator) Err() error    { return it.err }
func (it *mergingIterator) Close() error {
	if it.closed {
		return nil
	}
	it.closed = true
	var errs []error
	for _, src := range it.sources {
		if err := src.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	it.sources = nil
	return errors.Join(errs...)
}
