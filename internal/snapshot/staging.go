package snapshot

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultMaxStagingBytes bounds temporary staged snapshot disk usage (1 GiB).
	DefaultMaxStagingBytes int64 = 1024 * 1024 * 1024

	// DefaultStagingTTL bounds how long idle incomplete transfers are retained.
	DefaultStagingTTL = 10 * time.Minute

	stagingMagic = "RKVXS01\x00"
)

var (
	// ErrTransferNotFound indicates no staged transfer exists for transferID.
	ErrTransferNotFound = errors.New("snapshot: transfer not found")

	// ErrTransferMismatch indicates chunk metadata does not match the active transfer.
	ErrTransferMismatch = errors.New("snapshot: transfer metadata mismatch")

	// ErrCorruptChunk indicates a chunk failed CRC32C verification.
	ErrCorruptChunk = errors.New("snapshot: corrupt chunk checksum")

	// ErrUnexpectedOffset indicates an out-of-order chunk offset.
	ErrUnexpectedOffset = errors.New("snapshot: unexpected chunk offset")

	// ErrStagingQuotaExceeded indicates staging directory disk limit would be exceeded.
	ErrStagingQuotaExceeded = errors.New("snapshot: staging disk quota exceeded")
)

// StagingMeta describes persisted metadata for a resumable InstallSnapshot transfer.
type StagingMeta struct {
	TransferID        string
	LeaderID          string
	Term              uint64
	Index             uint64
	SnapTerm          uint64
	TotalBytes        uint64
	TotalCRC32C       uint32
	AcceptedOffset    uint64
	NextSeq           uint64
	UpdatedAtUnixNano int64
	Membership        []Member
}

// StagingStore persists resumable InstallSnapshot chunks and metadata on disk,
// handling duplicates, out-of-order rejections, quotas, and orphan cleanup.
type StagingStore struct {
	mu        sync.Mutex
	dir       string
	maxBytes  int64
	ttl       time.Duration
	logger    *slog.Logger
	transfers map[string]*StagingMeta
}

// NewStagingStore opens dir and recovers any incomplete snapshot transfers.
func NewStagingStore(dir string, maxBytes int64, ttl time.Duration, logger *slog.Logger) (*StagingStore, error) {
	if dir == "" {
		return nil, errors.New("snapshot: staging dir is required")
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxStagingBytes
	}
	if ttl <= 0 {
		ttl = DefaultStagingTTL
	}
	if logger == nil {
		logger = slog.Default()
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("snapshot: create staging dir: %w", err)
	}

	s := &StagingStore{
		dir:       dir,
		maxBytes:  maxBytes,
		ttl:       ttl,
		logger:    logger,
		transfers: make(map[string]*StagingMeta),
	}
	if err := s.loadExisting(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *StagingStore) loadExisting() error {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return fmt.Errorf("snapshot: read staging dir: %w", err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasSuffix(name, ".tmp") {
			if rerr := removeIgnoreNotExist(filepath.Join(s.dir, name)); rerr != nil {
				s.logger.Warn("snapshot: remove temp staging file", "file", name, "err", rerr)
			}
			continue
		}
		if !strings.HasSuffix(name, ".meta") {
			continue
		}
		metaPath := filepath.Clean(filepath.Join(s.dir, name))
		raw, rerr := os.ReadFile(metaPath) //nolint:gosec // inside s.dir
		if rerr != nil {
			continue
		}
		meta, derr := DecodeStagingMeta(raw)
		if derr != nil {
			s.logger.Warn("snapshot: removing corrupt staging metadata", "file", name, "err", derr)
			if rmErr := removeIgnoreNotExist(metaPath); rmErr != nil {
				s.logger.Warn("snapshot: remove corrupt staging metadata failed", "file", name, "err", rmErr)
			}
			continue
		}
		partPath := s.partPath(meta.TransferID)
		info, serr := os.Stat(partPath)
		if serr != nil {
			if rmErr := removeIgnoreNotExist(metaPath); rmErr != nil {
				s.logger.Warn("snapshot: remove orphan staging metadata failed", "file", name, "err", rmErr)
			}
			continue
		}
		if uint64(max(0, info.Size())) < meta.AcceptedOffset {
			// Part file was shorter than persisted metadata; clamp safely to persisted size.
			meta.AcceptedOffset = uint64(max(0, info.Size()))
		} else if uint64(max(0, info.Size())) > meta.AcceptedOffset {
			// Truncate torn trailing bytes written before crash prior to atomic .meta rename.
			f, oerr := os.OpenFile(filepath.Clean(partPath), os.O_RDWR, 0o600) //nolint:gosec // inside s.dir
			if oerr == nil {
				if terr := truncateAndClose(f, int64(meta.AcceptedOffset)); terr != nil { //nolint:gosec // bounded by file size
					s.logger.Warn("snapshot: truncate torn staging part failed", "file", partPath, "err", terr)
				}
			}
		}
		s.transfers[meta.TransferID] = &meta
	}
	return nil
}

// Status returns persisted progress for transferID if it matches (index, term, totalBytes, totalCRC).
func (s *StagingStore) Status(transferID string, index, snapTerm, totalBytes uint64, totalCRC uint32) (uint64, bool, error) {
	if !validTransferID(transferID) {
		return 0, false, fmt.Errorf("%w: invalid transfer_id", ErrTransferMismatch)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanupExpiredLocked(time.Now())

	meta, ok := s.transfers[transferID]
	if !ok {
		return 0, false, nil
	}
	if meta.Index != index || meta.SnapTerm != snapTerm || meta.TotalBytes != totalBytes || meta.TotalCRC32C != totalCRC {
		return 0, false, nil
	}
	return meta.AcceptedOffset, true, nil
}

// BeginOrResume validates transfer metadata, creates or opens the staging file,
// and returns the current safely persisted offset.
func (s *StagingStore) BeginOrResume(req StagingMeta) (uint64, error) {
	if !validTransferID(req.TransferID) {
		return 0, fmt.Errorf("%w: invalid transfer_id %q", ErrTransferMismatch, req.TransferID)
	}
	if req.TotalBytes > MaxBodySize {
		return 0, fmt.Errorf("%w: snapshot total_bytes %d exceeds max %d", ErrCorruptSnapshot, req.TotalBytes, MaxBodySize)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.cleanupExpiredLocked(now)

	// Evict any transfers strictly superseded by a newer snapshot index.
	for id, existing := range s.transfers {
		if id != req.TransferID && existing.Index < req.Index {
			s.removeLocked(id)
		}
	}

	if existing, ok := s.transfers[req.TransferID]; ok {
		if existing.Index != req.Index || existing.SnapTerm != req.SnapTerm ||
			existing.TotalBytes != req.TotalBytes || existing.TotalCRC32C != req.TotalCRC32C {
			return 0, fmt.Errorf("%w: transfer %s parameters do not match active transfer", ErrTransferMismatch, req.TransferID)
		}
		if req.Term > existing.Term {
			existing.Term = req.Term
		}
		if req.LeaderID != "" {
			existing.LeaderID = req.LeaderID
		}
		if len(req.Membership) > 0 {
			existing.Membership = append([]Member(nil), req.Membership...)
		}
		existing.UpdatedAtUnixNano = now.UnixNano()
		if err := s.saveMetaLocked(existing); err != nil {
			return 0, err
		}
		return existing.AcceptedOffset, nil
	}

	if err := s.ensureQuotaLocked(int64(req.TotalBytes)); err != nil { //nolint:gosec // bounded by MaxBodySize
		return 0, err
	}

	f, err := os.OpenFile(filepath.Clean(s.partPath(req.TransferID)), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600) //nolint:gosec // inside s.dir
	if err != nil {
		return 0, fmt.Errorf("snapshot: create staging part file: %w", err)
	}
	if err := f.Close(); err != nil {
		return 0, err
	}

	cp := req
	cp.AcceptedOffset = 0
	cp.NextSeq = 0
	cp.UpdatedAtUnixNano = now.UnixNano()
	cp.Membership = append([]Member(nil), req.Membership...)
	if err := s.saveMetaLocked(&cp); err != nil {
		if rmErr := removeIgnoreNotExist(s.partPath(req.TransferID)); rmErr != nil {
			return 0, errors.Join(err, rmErr)
		}
		return 0, err
	}
	s.transfers[req.TransferID] = &cp
	return 0, nil
}

// AppendChunk verifies chunk CRC and offset, persists new bytes, handles idempotent
// duplicate retries safely, and returns the updated accepted offset.
func (s *StagingStore) AppendChunk(transferID string, seq, offset uint64, chunkCRC uint32, data []byte) (uint64, error) {
	if !validTransferID(transferID) {
		return 0, fmt.Errorf("%w: invalid transfer_id", ErrTransferMismatch)
	}
	if chunkCRC != 0 {
		got := crc32.Checksum(data, castagnoliTable)
		if got != chunkCRC {
			return 0, fmt.Errorf("%w: got 0x%08x want 0x%08x", ErrCorruptChunk, got, chunkCRC)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	meta, ok := s.transfers[transferID]
	if !ok {
		return 0, ErrTransferNotFound
	}

	chunkEnd := offset + uint64(len(data))
	if chunkEnd > meta.TotalBytes {
		return meta.AcceptedOffset, fmt.Errorf("%w: chunk end %d exceeds total_bytes %d", ErrUnexpectedOffset, chunkEnd, meta.TotalBytes)
	}
	if offset > meta.AcceptedOffset {
		return meta.AcceptedOffset, fmt.Errorf("%w: got offset %d, expected %d", ErrUnexpectedOffset, offset, meta.AcceptedOffset)
	}

	partPath := filepath.Clean(s.partPath(transferID))
	// Duplicate / already-persisted prefix chunk: verify exact byte match before idempotent ack.
	if chunkEnd <= meta.AcceptedOffset {
		if err := verifyRangeMatches(partPath, offset, data); err != nil {
			return meta.AcceptedOffset, err
		}
		meta.UpdatedAtUnixNano = time.Now().UnixNano()
		return meta.AcceptedOffset, nil
	}

	// Handle partial overlap cleanly if a retried chunk straddles AcceptedOffset.
	appendOffset := offset
	toWrite := data
	if offset < meta.AcceptedOffset {
		overlap := int(meta.AcceptedOffset - offset) //nolint:gosec // offset < AcceptedOffset <= MaxBodySize
		if err := verifyRangeMatches(partPath, offset, data[:overlap]); err != nil {
			return meta.AcceptedOffset, err
		}
		appendOffset = meta.AcceptedOffset
		toWrite = data[overlap:]
	}

	if err := s.ensureQuotaLocked(int64(len(toWrite))); err != nil {
		return meta.AcceptedOffset, err
	}

	f, err := os.OpenFile(partPath, os.O_RDWR, 0o600) //nolint:gosec // inside s.dir
	if err != nil {
		return meta.AcceptedOffset, fmt.Errorf("snapshot: open staging part: %w", err)
	}
	_, werr := f.WriteAt(toWrite, int64(appendOffset)) //nolint:gosec // bounded by MaxBodySize
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		return meta.AcceptedOffset, fmt.Errorf("snapshot: write staging chunk: %w", err)
	}

	meta.AcceptedOffset = chunkEnd
	if seq+1 > meta.NextSeq {
		meta.NextSeq = seq + 1
	}
	meta.UpdatedAtUnixNano = time.Now().UnixNano()
	if err := s.saveMetaLocked(meta); err != nil {
		return meta.AcceptedOffset, err
	}
	return meta.AcceptedOffset, nil
}

// Finalize verifies full snapshot length and overall CRC32C and returns the assembled bytes.
func (s *StagingStore) Finalize(transferID string) ([]byte, StagingMeta, error) {
	if !validTransferID(transferID) {
		return nil, StagingMeta{}, fmt.Errorf("%w: invalid transfer_id", ErrTransferMismatch)
	}
	s.mu.Lock()
	meta, ok := s.transfers[transferID]
	if !ok {
		s.mu.Unlock()
		return nil, StagingMeta{}, ErrTransferNotFound
	}
	if meta.AcceptedOffset != meta.TotalBytes {
		acc := meta.AcceptedOffset
		tot := meta.TotalBytes
		s.mu.Unlock()
		return nil, StagingMeta{}, fmt.Errorf("%w: incomplete transfer (%d/%d bytes)", ErrUnexpectedOffset, acc, tot)
	}
	cp := *meta
	cp.Membership = append([]Member(nil), meta.Membership...)
	s.mu.Unlock()

	raw, err := os.ReadFile(filepath.Clean(s.partPath(transferID))) //nolint:gosec // inside s.dir
	if err != nil {
		return nil, StagingMeta{}, fmt.Errorf("snapshot: read completed staging part: %w", err)
	}
	if uint64(len(raw)) != cp.TotalBytes {
		return nil, StagingMeta{}, fmt.Errorf("%w: staged file length %d != %d", ErrCorruptSnapshot, len(raw), cp.TotalBytes)
	}
	gotCRC := crc32.Checksum(raw, castagnoliTable)
	if cp.TotalCRC32C != 0 && gotCRC != cp.TotalCRC32C {
		return nil, StagingMeta{}, fmt.Errorf("%w: overall snapshot crc32c mismatch (got 0x%08x, want 0x%08x)", ErrCorruptSnapshot, gotCRC, cp.TotalCRC32C)
	}
	return raw, cp, nil
}

// Complete removes persisted staging files for transferID after successful installation.
func (s *StagingStore) Complete(transferID string) {
	if !validTransferID(transferID) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeLocked(transferID)
}

// CleanupExpired evicts staging transfers older than s.ttl.
func (s *StagingStore) CleanupExpired() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cleanupExpiredLocked(time.Now())
}

func (s *StagingStore) cleanupExpiredLocked(now time.Time) int {
	removed := 0
	cutoff := now.Add(-s.ttl).UnixNano()
	for id, meta := range s.transfers {
		if meta.UpdatedAtUnixNano < cutoff {
			s.removeLocked(id)
			removed++
		}
	}
	return removed
}

func (s *StagingStore) ensureQuotaLocked(needBytes int64) error {
	var used int64
	ids := make([]string, 0, len(s.transfers))
	for id, m := range s.transfers {
		used += int64(m.AcceptedOffset) //nolint:gosec // bounded
		ids = append(ids, id)
	}
	if used+needBytes <= s.maxBytes {
		return nil
	}
	// Evict oldest abandoned transfers first to reclaim space cleanly.
	sort.Slice(ids, func(i, j int) bool {
		return s.transfers[ids[i]].UpdatedAtUnixNano < s.transfers[ids[j]].UpdatedAtUnixNano
	})
	for _, id := range ids {
		if used+needBytes <= s.maxBytes {
			break
		}
		used -= int64(s.transfers[id].AcceptedOffset) //nolint:gosec // bounded
		s.removeLocked(id)
	}
	if used+needBytes > s.maxBytes {
		return ErrStagingQuotaExceeded
	}
	return nil
}

func (s *StagingStore) removeLocked(transferID string) {
	delete(s.transfers, transferID)
	if err := removeIgnoreNotExist(s.partPath(transferID)); err != nil {
		s.logger.Warn("snapshot: remove staging part failed", "transfer_id", transferID, "err", err)
	}
	if err := removeIgnoreNotExist(s.metaPath(transferID)); err != nil {
		s.logger.Warn("snapshot: remove staging meta failed", "transfer_id", transferID, "err", err)
	}
}

func (s *StagingStore) partPath(id string) string {
	return filepath.Join(s.dir, "xfer-"+id+".part")
}

func (s *StagingStore) metaPath(id string) string {
	return filepath.Join(s.dir, "xfer-"+id+".meta")
}

func (s *StagingStore) saveMetaLocked(meta *StagingMeta) (retErr error) {
	encoded, err := EncodeStagingMeta(*meta)
	if err != nil {
		return err
	}
	finalPath := filepath.Clean(s.metaPath(meta.TransferID))
	tmpPath := filepath.Clean(finalPath + ".tmp")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) //nolint:gosec // inside s.dir
	if err != nil {
		return fmt.Errorf("snapshot: create staging meta tmp: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			retErr = errors.Join(retErr, f.Close(), removeIgnoreNotExist(tmpPath))
		}
	}()
	if _, err := f.Write(encoded); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return err
	}
	cleanup = false
	return syncDir(s.dir)
}

// EncodeStagingMeta serializes StagingMeta with magic header and CRC32C checksum.
func EncodeStagingMeta(meta StagingMeta) ([]byte, error) {
	memBytes, err := encodeMembership(meta.Membership)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	buf.WriteString(stagingMagic)
	writeStrField(&buf, meta.TransferID)
	writeStrField(&buf, meta.LeaderID)
	var nums [52]byte
	binary.LittleEndian.PutUint64(nums[0:8], meta.Term)
	binary.LittleEndian.PutUint64(nums[8:16], meta.Index)
	binary.LittleEndian.PutUint64(nums[16:24], meta.SnapTerm)
	binary.LittleEndian.PutUint64(nums[24:32], meta.TotalBytes)
	binary.LittleEndian.PutUint32(nums[32:36], meta.TotalCRC32C)
	binary.LittleEndian.PutUint64(nums[36:44], meta.AcceptedOffset)
	binary.LittleEndian.PutUint64(nums[44:52], meta.NextSeq)
	buf.Write(nums[:])

	var tsBuf [12]byte
	binary.LittleEndian.PutUint64(tsBuf[0:8], uint64(meta.UpdatedAtUnixNano)) //nolint:gosec // int64 bits
	binary.LittleEndian.PutUint32(tsBuf[8:12], uint32(len(memBytes)))         //nolint:gosec // bounded
	buf.Write(tsBuf[:])
	buf.Write(memBytes)

	crc := crc32.Checksum(buf.Bytes(), castagnoliTable)
	var cbuf [4]byte
	binary.LittleEndian.PutUint32(cbuf[:], crc)
	buf.Write(cbuf[:])
	return buf.Bytes(), nil
}

// DecodeStagingMeta validates magic + CRC32C and decodes serialized StagingMeta.
func DecodeStagingMeta(raw []byte) (StagingMeta, error) {
	if len(raw) < len(stagingMagic)+52+12+4 {
		return StagingMeta{}, fmt.Errorf("%w: staging meta too short", ErrCorruptSnapshot)
	}
	if string(raw[:len(stagingMagic)]) != stagingMagic {
		return StagingMeta{}, fmt.Errorf("%w: bad staging meta magic", ErrCorruptSnapshot)
	}
	crcOff := len(raw) - 4
	want := binary.LittleEndian.Uint32(raw[crcOff:])
	if got := crc32.Checksum(raw[:crcOff], castagnoliTable); got != want {
		return StagingMeta{}, fmt.Errorf("%w: staging meta crc mismatch", ErrCorruptSnapshot)
	}

	pos := len(stagingMagic)
	xferID, nextPos, err := readStrField(raw[:crcOff], pos)
	if err != nil {
		return StagingMeta{}, err
	}
	leaderID, pos, err := readStrField(raw[:crcOff], nextPos)
	if err != nil {
		return StagingMeta{}, err
	}
	if pos+52+12 > crcOff {
		return StagingMeta{}, fmt.Errorf("%w: truncated staging meta numbers", ErrCorruptSnapshot)
	}
	meta := StagingMeta{
		TransferID:     xferID,
		LeaderID:       leaderID,
		Term:           binary.LittleEndian.Uint64(raw[pos : pos+8]),
		Index:          binary.LittleEndian.Uint64(raw[pos+8 : pos+16]),
		SnapTerm:       binary.LittleEndian.Uint64(raw[pos+16 : pos+24]),
		TotalBytes:     binary.LittleEndian.Uint64(raw[pos+24 : pos+32]),
		TotalCRC32C:    binary.LittleEndian.Uint32(raw[pos+32 : pos+36]),
		AcceptedOffset: binary.LittleEndian.Uint64(raw[pos+36 : pos+44]),
		NextSeq:        binary.LittleEndian.Uint64(raw[pos+44 : pos+52]),
	}
	pos += 52
	meta.UpdatedAtUnixNano = int64(binary.LittleEndian.Uint64(raw[pos : pos+8])) //nolint:gosec // restore int64
	memLen := binary.LittleEndian.Uint32(raw[pos+8 : pos+12])
	pos += 12
	if int(memLen) != crcOff-pos {
		return StagingMeta{}, fmt.Errorf("%w: staging meta membership length mismatch", ErrCorruptSnapshot)
	}
	members, derr := decodeMembership(raw[pos:crcOff])
	if derr != nil {
		return StagingMeta{}, derr
	}
	meta.Membership = members
	return meta, nil
}

func validTransferID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			continue
		}
		return false
	}
	return !strings.Contains(id, "..")
}

func writeStrField(buf *bytes.Buffer, s string) {
	var l [4]byte
	binary.LittleEndian.PutUint32(l[:], uint32(len(s))) //nolint:gosec // bounded
	buf.Write(l[:])
	buf.WriteString(s)
}

func readStrField(b []byte, pos int) (string, int, error) {
	if pos+4 > len(b) {
		return "", 0, fmt.Errorf("%w: short string length", ErrCorruptSnapshot)
	}
	n := binary.LittleEndian.Uint32(b[pos : pos+4])
	pos += 4
	if int(n) > len(b)-pos {
		return "", 0, fmt.Errorf("%w: short string body", ErrCorruptSnapshot)
	}
	return string(b[pos : pos+int(n)]), pos + int(n), nil
}

func verifyRangeMatches(partPath string, offset uint64, want []byte) (retErr error) {
	if len(want) == 0 {
		return nil
	}
	f, err := os.Open(filepath.Clean(partPath)) //nolint:gosec // validated inside s.dir
	if err != nil {
		return err
	}
	defer func() {
		retErr = errors.Join(retErr, f.Close())
	}()
	existing := make([]byte, len(want))
	if _, err := io.ReadFull(io.NewSectionReader(f, int64(offset), int64(len(want))), existing); err != nil { //nolint:gosec // offset bounded by MaxBodySize
		return err
	}
	if !bytes.Equal(existing, want) {
		return fmt.Errorf("%w: duplicate chunk at offset %d differs from staged data", ErrTransferMismatch, offset)
	}
	return nil
}

func truncateAndClose(f *os.File, sz int64) error {
	return errors.Join(f.Truncate(sz), f.Sync(), f.Close())
}

func removeIgnoreNotExist(path string) error {
	err := os.Remove(filepath.Clean(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
