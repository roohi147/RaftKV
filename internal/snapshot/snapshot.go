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
	"regexp"
	"sort"
	"strconv"
	"sync"
)

const (
	// DefaultRetain is the default number of snapshots to retain (§5.1).
	DefaultRetain = 2

	// HeaderVersion is the current snapshot binary format version.
	HeaderVersion uint16 = 1

	// MaxConfigSize bounds membership config size in a snapshot header.
	MaxConfigSize = 16 * 1024 * 1024 // 16 MiB

	// MaxBodySize bounds snapshot body allocation on decode.
	MaxBodySize = 512 * 1024 * 1024 // 512 MiB

	// fixedHeaderPrefixSize:
	// magic(4) + version(2) + flags(2) + index(8) + term(8) + bodyLen(8) + bodyCRC(4) + configLen(4) = 40
	fixedHeaderPrefixSize = 40
	headerCRCSize         = 4
)

var (
	// ErrCorruptSnapshot indicates a snapshot failed magic, version, or CRC verification.
	ErrCorruptSnapshot = errors.New("snapshot: corrupt snapshot")

	// ErrNotFound indicates no valid snapshot exists in the snapshot directory.
	ErrNotFound = errors.New("snapshot: no valid snapshot found")

	magicBytes      = [4]byte{'R', 'K', 'V', 'S'}
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
	snapFilePattern = regexp.MustCompile(`^snap-(\d+)-(\d+)\.snap$`)
)

// MemberRole identifies a cluster member's voting status in snapshot metadata.
type MemberRole uint8

const (
	// MemberVoter is a full voting Raft member.
	MemberVoter MemberRole = 0
	// MemberLearner is a non-voting learner catching up before promotion.
	MemberLearner MemberRole = 1
)

// Member represents a cluster node recorded in a snapshot's membership config.
type Member struct {
	ID       string
	RaftAddr string
	Role     MemberRole
}

// Header stores verified snapshot metadata and checksums.
type Header struct {
	Version    uint16
	Flags      uint16
	Index      uint64
	Term       uint64
	BodyLen    uint64
	BodyCRC32C uint32
	Membership []Member
}

// Snapshot represents a full verified snapshot (header + state-machine body).
type Snapshot struct {
	Header Header
	Body   []byte
}

// Store manages atomic creation, verification, retention, and loading of snapshots.
type Store struct {
	mu     sync.Mutex
	dir    string
	retain int
	logger *slog.Logger
}

// NewStore opens or creates a snapshot directory at dir, retaining up to retain
// most recent valid snapshots (defaults to DefaultRetain if <= 0).
func NewStore(dir string, retain int, logger *slog.Logger) (*Store, error) {
	if dir == "" {
		return nil, errors.New("snapshot: dir is required")
	}
	if retain <= 0 {
		retain = DefaultRetain
	}
	if logger == nil {
		logger = slog.Default()
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("snapshot: create dir: %w", err)
	}
	return &Store{
		dir:    dir,
		retain: retain,
		logger: logger,
	}, nil
}

// Filename returns the canonical snapshot filename for (term, index).
func Filename(term, index uint64) string {
	return fmt.Sprintf("snap-%016d-%016d.snap", term, index)
}

// ParseFilename extracts (term, index) from a snapshot filename.
func ParseFilename(name string) (term, index uint64, ok bool) {
	m := snapFilePattern.FindStringSubmatch(name)
	if m == nil {
		return 0, 0, false
	}
	t, err1 := strconv.ParseUint(m[1], 10, 64)
	idx, err2 := strconv.ParseUint(m[2], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return t, idx, true
}

// EncodeSnapshot serializes a complete verified snapshot file payload
// (header + body) suitable for atomic persistence or backup streaming.
func EncodeSnapshot(snap Snapshot) ([]byte, error) {
	if len(snap.Body) > MaxBodySize {
		return nil, fmt.Errorf("%w: body size %d exceeds max %d", ErrCorruptSnapshot, len(snap.Body), MaxBodySize)
	}
	hdr := snap.Header
	hdr.Version = HeaderVersion
	hdr.BodyLen = uint64(len(snap.Body))
	hdr.BodyCRC32C = crc32.Checksum(snap.Body, castagnoliTable)

	hdrBytes, err := EncodeHeader(hdr)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(hdrBytes)+len(snap.Body))
	out = append(out, hdrBytes...)
	out = append(out, snap.Body...)
	return out, nil
}

// Save atomically persists snap to disk (write *.tmp -> fsync file -> rename -> fsync dir)
// and prunes snapshots beyond the configured retention count. Concurrent calls are serialized.
func (s *Store) Save(snap Snapshot) (finalPath string, retErr error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(snap.Body) > MaxBodySize {
		return "", fmt.Errorf("%w: body size %d exceeds max %d", ErrCorruptSnapshot, len(snap.Body), MaxBodySize)
	}
	hdr := snap.Header
	hdr.Version = HeaderVersion
	hdr.BodyLen = uint64(len(snap.Body))
	hdr.BodyCRC32C = crc32.Checksum(snap.Body, castagnoliTable)

	hdrBytes, err := EncodeHeader(hdr)
	if err != nil {
		return "", err
	}

	finalName := Filename(snap.Header.Term, snap.Header.Index)
	finalPath = filepath.Join(s.dir, finalName)
	tmpPath := filepath.Clean(finalPath + ".tmp")

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) //nolint:gosec // tmpPath is constructed inside s.dir
	if err != nil {
		return "", fmt.Errorf("snapshot: create temp file: %w", err)
	}

	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			retErr = errors.Join(retErr, f.Close(), os.Remove(tmpPath))
		}
	}()

	if _, err := f.Write(hdrBytes); err != nil {
		return "", fmt.Errorf("snapshot: write header: %w", err)
	}
	if _, err := f.Write(snap.Body); err != nil {
		return "", fmt.Errorf("snapshot: write snapshot: %w", err)
	}
	if err := f.Sync(); err != nil {
		return "", fmt.Errorf("snapshot: fsync temp file: %w", err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("snapshot: close temp file: %w", err)
	}

	if err := os.Rename(tmpPath, finalPath); err != nil {
		return "", fmt.Errorf("snapshot: atomic rename: %w", err)
	}
	cleanupTmp = false

	if err := syncDir(s.dir); err != nil {
		return "", err
	}

	if err := s.pruneOld(); err != nil {
		s.logger.Warn("snapshot: prune old snapshots failed", "err", err)
	}

	return finalPath, nil
}

// LoadLatest loads the newest valid snapshot (verified by both header and body
// CRC32C). If the newest snapshot is corrupt, it logs a warning and falls back
// to older snapshots. Returns ErrNotFound if no valid snapshot exists.
func (s *Store) LoadLatest() (Snapshot, error) {
	files, err := s.listOrderedDesc()
	if err != nil {
		return Snapshot{}, err
	}
	if len(files) == 0 {
		return Snapshot{}, ErrNotFound
	}

	for _, entry := range files {
		snap, lerr := LoadFile(entry.path)
		if lerr != nil {
			s.logger.Warn("snapshot: skipping corrupt snapshot, trying older fallback",
				"file", filepath.Base(entry.path),
				"err", lerr,
			)
			continue
		}
		return snap, nil
	}

	return Snapshot{}, ErrNotFound
}

// List returns all snapshot file paths ordered newest-first by (term, index).
func (s *Store) List() ([]string, error) {
	entries, err := s.listOrderedDesc()
	if err != nil {
		return nil, err
	}
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.path
	}
	return out, nil
}

// LoadFile reads and verifies a single snapshot file from path.
func LoadFile(path string) (snap Snapshot, retErr error) {
	f, err := os.Open(filepath.Clean(path)) //nolint:gosec // path is a snapshot file selected from configured directory
	if err != nil {
		return Snapshot{}, fmt.Errorf("snapshot: open %s: %w", path, err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil && retErr == nil {
			retErr = fmt.Errorf("snapshot: close %s: %w", path, cerr)
		}
	}()

	hdr, _, err := DecodeHeader(f)
	if err != nil {
		return Snapshot{}, err
	}
	if hdr.BodyLen > MaxBodySize {
		return Snapshot{}, fmt.Errorf("%w: body length %d exceeds max %d", ErrCorruptSnapshot, hdr.BodyLen, MaxBodySize)
	}

	body := make([]byte, hdr.BodyLen)
	if _, err := io.ReadFull(f, body); err != nil {
		return Snapshot{}, fmt.Errorf("%w: read body: %w", ErrCorruptSnapshot, err)
	}

	// Ensure there are no unexpected trailing bytes indicating corruption/garbled file.
	var extra [1]byte
	if n, err := f.Read(extra[:]); n > 0 || (err != nil && !errors.Is(err, io.EOF)) {
		return Snapshot{}, fmt.Errorf("%w: unexpected trailing data after body", ErrCorruptSnapshot)
	}

	actualCRC := crc32.Checksum(body, castagnoliTable)
	if actualCRC != hdr.BodyCRC32C {
		return Snapshot{}, fmt.Errorf("%w: body crc32c mismatch (got 0x%08x, want 0x%08x)", ErrCorruptSnapshot, actualCRC, hdr.BodyCRC32C)
	}

	return Snapshot{Header: hdr, Body: body}, nil
}

// EncodeHeader serializes hdr into its binary representation ending with HeaderCRC32C.
func EncodeHeader(hdr Header) ([]byte, error) {
	cfgBytes, err := encodeMembership(hdr.Membership)
	if err != nil {
		return nil, err
	}
	if len(cfgBytes) > MaxConfigSize {
		return nil, fmt.Errorf("%w: config size %d exceeds max %d", ErrCorruptSnapshot, len(cfgBytes), MaxConfigSize)
	}

	totalLen := fixedHeaderPrefixSize + len(cfgBytes) + headerCRCSize
	buf := make([]byte, totalLen)
	copy(buf[0:4], magicBytes[:])
	binary.LittleEndian.PutUint16(buf[4:6], hdr.Version)
	binary.LittleEndian.PutUint16(buf[6:8], hdr.Flags)
	binary.LittleEndian.PutUint64(buf[8:16], hdr.Index)
	binary.LittleEndian.PutUint64(buf[16:24], hdr.Term)
	binary.LittleEndian.PutUint64(buf[24:32], hdr.BodyLen)
	binary.LittleEndian.PutUint32(buf[32:36], hdr.BodyCRC32C)
	binary.LittleEndian.PutUint32(buf[36:40], uint32(len(cfgBytes))) //nolint:gosec // bounded by MaxConfigSize
	copy(buf[40:40+len(cfgBytes)], cfgBytes)

	crcOffset := 40 + len(cfgBytes)
	hdrCRC := crc32.Checksum(buf[:crcOffset], castagnoliTable)
	binary.LittleEndian.PutUint32(buf[crcOffset:crcOffset+4], hdrCRC)
	return buf, nil
}

// DecodeHeader reads and verifies a snapshot header from r, returning the Header
// and total header byte length consumed.
func DecodeHeader(r io.Reader) (Header, int64, error) {
	var prefix [fixedHeaderPrefixSize]byte
	n, err := io.ReadFull(r, prefix[:])
	if err != nil {
		return Header{}, int64(n), fmt.Errorf("%w: short header prefix: %w", ErrCorruptSnapshot, err)
	}
	if !bytes.Equal(prefix[0:4], magicBytes[:]) {
		return Header{}, int64(n), fmt.Errorf("%w: bad magic bytes", ErrCorruptSnapshot)
	}
	ver := binary.LittleEndian.Uint16(prefix[4:6])
	if ver != HeaderVersion {
		return Header{}, int64(n), fmt.Errorf("%w: unsupported version %d", ErrCorruptSnapshot, ver)
	}
	cfgLen := binary.LittleEndian.Uint32(prefix[36:40])
	if cfgLen > MaxConfigSize {
		return Header{}, int64(n), fmt.Errorf("%w: config length %d exceeds max %d", ErrCorruptSnapshot, cfgLen, MaxConfigSize)
	}

	rest := make([]byte, int(cfgLen)+headerCRCSize)
	rn, err := io.ReadFull(r, rest)
	total := int64(n) + int64(rn)
	if err != nil {
		return Header{}, total, fmt.Errorf("%w: short header tail: %w", ErrCorruptSnapshot, err)
	}

	cfgBytes := rest[:cfgLen]
	expectedCRC := binary.LittleEndian.Uint32(rest[cfgLen:])

	h := crc32.New(castagnoliTable)
	_, _ = h.Write(prefix[:])
	_, _ = h.Write(cfgBytes)
	if actualCRC := h.Sum32(); actualCRC != expectedCRC {
		return Header{}, total, fmt.Errorf("%w: header crc32c mismatch (got 0x%08x, want 0x%08x)", ErrCorruptSnapshot, actualCRC, expectedCRC)
	}

	members, err := decodeMembership(cfgBytes)
	if err != nil {
		return Header{}, total, err
	}

	return Header{
		Version:    ver,
		Flags:      binary.LittleEndian.Uint16(prefix[6:8]),
		Index:      binary.LittleEndian.Uint64(prefix[8:16]),
		Term:       binary.LittleEndian.Uint64(prefix[16:24]),
		BodyLen:    binary.LittleEndian.Uint64(prefix[24:32]),
		BodyCRC32C: binary.LittleEndian.Uint32(prefix[32:36]),
		Membership: members,
	}, total, nil
}

func encodeMembership(members []Member) ([]byte, error) {
	// Sort a copy for deterministic encoding.
	sorted := make([]Member, len(members))
	copy(sorted, members)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].ID < sorted[j].ID
	})

	var buf bytes.Buffer
	var num [4]byte
	binary.LittleEndian.PutUint32(num[:], uint32(len(sorted))) //nolint:gosec // cluster size fits in uint32
	buf.Write(num[:])

	for _, m := range sorted {
		if len(m.ID) > 65535 || len(m.RaftAddr) > 65535 {
			return nil, fmt.Errorf("%w: member field too long", ErrCorruptSnapshot)
		}
		var hdr [5]byte
		binary.LittleEndian.PutUint16(hdr[0:2], uint16(len(m.ID)))       //nolint:gosec // bounded above
		binary.LittleEndian.PutUint16(hdr[2:4], uint16(len(m.RaftAddr))) //nolint:gosec // bounded above
		hdr[4] = byte(m.Role)
		buf.Write(hdr[:])
		buf.WriteString(m.ID)
		buf.WriteString(m.RaftAddr)
	}
	return buf.Bytes(), nil
}

func decodeMembership(data []byte) ([]Member, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("%w: membership too short", ErrCorruptSnapshot)
	}
	count := int(binary.LittleEndian.Uint32(data[0:4]))
	pos := 4
	// Each member requires at least 5 header bytes, so guard against absurd counts.
	if count > (len(data)-pos)/5 {
		return nil, fmt.Errorf("%w: invalid member count %d", ErrCorruptSnapshot, count)
	}
	members := make([]Member, 0, count)
	for range count {
		if pos+5 > len(data) {
			return nil, fmt.Errorf("%w: truncated member header", ErrCorruptSnapshot)
		}
		idLen := int(binary.LittleEndian.Uint16(data[pos : pos+2]))
		addrLen := int(binary.LittleEndian.Uint16(data[pos+2 : pos+4]))
		role := MemberRole(data[pos+4])
		pos += 5
		if role > MemberLearner {
			return nil, fmt.Errorf("%w: invalid member role %d", ErrCorruptSnapshot, role)
		}
		if pos+idLen+addrLen > len(data) {
			return nil, fmt.Errorf("%w: truncated member fields", ErrCorruptSnapshot)
		}
		id := string(data[pos : pos+idLen])
		addr := string(data[pos+idLen : pos+idLen+addrLen])
		pos += idLen + addrLen
		members = append(members, Member{ID: id, RaftAddr: addr, Role: role})
	}
	if pos != len(data) {
		return nil, fmt.Errorf("%w: trailing bytes in membership", ErrCorruptSnapshot)
	}
	return members, nil
}

type snapFile struct {
	path  string
	term  uint64
	index uint64
}

func (s *Store) listOrderedDesc() ([]snapFile, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, fmt.Errorf("snapshot: read dir: %w", err)
	}
	var out []snapFile
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		term, index, ok := ParseFilename(e.Name())
		if !ok {
			continue
		}
		out = append(out, snapFile{
			path:  filepath.Join(s.dir, e.Name()),
			term:  term,
			index: index,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].term != out[j].term {
			return out[i].term > out[j].term
		}
		return out[i].index > out[j].index
	})
	return out, nil
}

func (s *Store) pruneOld() error {
	files, err := s.listOrderedDesc()
	if err != nil {
		return err
	}
	if len(files) <= s.retain {
		return nil
	}
	for _, f := range files[s.retain:] {
		if err := os.Remove(f.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("snapshot: remove old snapshot %s: %w", f.path, err)
		}
	}
	return syncDir(s.dir)
}

func syncDir(dir string) (retErr error) {
	d, err := os.Open(filepath.Clean(dir)) //nolint:gosec // dir is validated configuration path
	if err != nil {
		return fmt.Errorf("snapshot: open dir for fsync: %w", err)
	}
	defer func() {
		if cerr := d.Close(); cerr != nil && retErr == nil {
			retErr = fmt.Errorf("snapshot: close dir after fsync: %w", cerr)
		}
	}()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("snapshot: fsync dir: %w", err)
	}
	return nil
}
