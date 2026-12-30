package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

const (
	manifestMagic   = "RKVMNF01"
	manifestFile    = "MANIFEST"
	manifestTmpFile = "MANIFEST.tmp"
)

var manifestCastagnoli = crc32.MakeTable(crc32.Castagnoli)

type manifestState struct {
	NextFileNum    uint64
	NextWALNum     uint64
	LastFlushedSeq uint64
	OldestLiveWAL  uint64
	Tables         []sstableMeta
}

func saveManifest(dir string, st manifestState) (retErr error) {
	var buf bytes.Buffer
	buf.WriteString(manifestMagic)

	var hdr [36]byte
	binary.LittleEndian.PutUint64(hdr[0:8], st.NextFileNum)
	binary.LittleEndian.PutUint64(hdr[8:16], st.NextWALNum)
	binary.LittleEndian.PutUint64(hdr[16:24], st.LastFlushedSeq)
	binary.LittleEndian.PutUint64(hdr[24:32], st.OldestLiveWAL)
	binary.LittleEndian.PutUint32(hdr[32:36], uint32(len(st.Tables))) //nolint:gosec // table count fits uint32
	buf.Write(hdr[:])

	for _, t := range st.Tables {
		var th [36]byte
		binary.LittleEndian.PutUint64(th[0:8], t.ID)
		binary.LittleEndian.PutUint32(th[8:12], uint32(max(0, t.Level))) //nolint:gosec // non-negative level
		binary.LittleEndian.PutUint64(th[12:20], uint64(max(0, t.SizeBytes)))
		binary.LittleEndian.PutUint64(th[20:28], t.MaxSeq)
		binary.LittleEndian.PutUint64(th[28:36], t.EntryCount)
		buf.Write(th[:])

		var kl [8]byte
		binary.LittleEndian.PutUint32(kl[0:4], uint32(len(t.MinKey))) //nolint:gosec // bounded
		binary.LittleEndian.PutUint32(kl[4:8], uint32(len(t.MaxKey))) //nolint:gosec // bounded
		buf.Write(kl[:])
		buf.Write(t.MinKey)
		buf.Write(t.MaxKey)
	}

	sum := crc32.Checksum(buf.Bytes(), manifestCastagnoli)
	var crcBuf [4]byte
	binary.LittleEndian.PutUint32(crcBuf[:], sum)
	buf.Write(crcBuf[:])

	tmpPath := filepath.Clean(filepath.Join(dir, manifestTmpFile))
	finalPath := filepath.Clean(filepath.Join(dir, manifestFile))

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) //nolint:gosec // path inside engine dir
	if err != nil {
		return fmt.Errorf("storage: create manifest tmp: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			retErr = errors.Join(retErr, f.Close(), os.Remove(tmpPath))
		}
	}()

	if _, err := f.Write(buf.Bytes()); err != nil {
		return fmt.Errorf("storage: write manifest: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("storage: sync manifest: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("storage: close manifest: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("storage: rename manifest: %w", err)
	}
	cleanup = false
	return syncPathDir(dir)
}

func loadManifest(dir string) (manifestState, bool, error) {
	path := filepath.Clean(filepath.Join(dir, manifestFile))
	raw, err := os.ReadFile(path) //nolint:gosec // path inside engine dir
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return manifestState{
				NextFileNum:   1,
				NextWALNum:    1,
				OldestLiveWAL: 1,
			}, false, nil
		}
		return manifestState{}, false, fmt.Errorf("%w: read manifest: %w", ErrCorruptManifest, err)
	}
	st, derr := decodeManifest(raw)
	if derr != nil {
		return manifestState{}, false, derr
	}
	return st, true, nil
}

func decodeManifest(raw []byte) (manifestState, error) {
	const minSize = 8 + 36 + 4
	if len(raw) < minSize {
		return manifestState{}, fmt.Errorf("%w: manifest too short (%d bytes)", ErrCorruptManifest, len(raw))
	}
	if string(raw[0:8]) != manifestMagic {
		return manifestState{}, fmt.Errorf("%w: bad manifest magic", ErrCorruptManifest)
	}
	payloadEnd := len(raw) - 4
	wantCRC := binary.LittleEndian.Uint32(raw[payloadEnd:])
	if got := crc32.Checksum(raw[:payloadEnd], manifestCastagnoli); got != wantCRC {
		return manifestState{}, fmt.Errorf("%w: crc32c mismatch (got 0x%08x, want 0x%08x)", ErrCorruptManifest, got, wantCRC)
	}

	pos := 8
	st := manifestState{
		NextFileNum:    binary.LittleEndian.Uint64(raw[pos : pos+8]),
		NextWALNum:     binary.LittleEndian.Uint64(raw[pos+8 : pos+16]),
		LastFlushedSeq: binary.LittleEndian.Uint64(raw[pos+16 : pos+24]),
		OldestLiveWAL:  binary.LittleEndian.Uint64(raw[pos+24 : pos+32]),
	}
	count := binary.LittleEndian.Uint32(raw[pos+32 : pos+36])
	pos += 36
	if int(count) > payloadEnd {
		return manifestState{}, fmt.Errorf("%w: impossible table count %d", ErrCorruptManifest, count)
	}

	st.Tables = make([]sstableMeta, 0, count)
	for range count {
		if pos+44 > payloadEnd {
			return manifestState{}, fmt.Errorf("%w: truncated table metadata", ErrCorruptManifest)
		}
		id := binary.LittleEndian.Uint64(raw[pos : pos+8])
		level := int(binary.LittleEndian.Uint32(raw[pos+8 : pos+12]))
		sizeBytes := int64(binary.LittleEndian.Uint64(raw[pos+12 : pos+20])) //nolint:gosec // bounded by file sizes
		maxSeq := binary.LittleEndian.Uint64(raw[pos+20 : pos+28])
		entryCount := binary.LittleEndian.Uint64(raw[pos+28 : pos+36])
		minLen := binary.LittleEndian.Uint32(raw[pos+36 : pos+40])
		maxLen := binary.LittleEndian.Uint32(raw[pos+40 : pos+44])
		pos += 44

		if int(minLen)+int(maxLen) > payloadEnd-pos {
			return manifestState{}, fmt.Errorf("%w: invalid key bounds", ErrCorruptManifest)
		}
		minKey := make([]byte, minLen)
		copy(minKey, raw[pos:pos+int(minLen)])
		pos += int(minLen)
		maxKey := make([]byte, maxLen)
		copy(maxKey, raw[pos:pos+int(maxLen)])
		pos += int(maxLen)

		st.Tables = append(st.Tables, sstableMeta{
			ID:         id,
			Level:      level,
			SizeBytes:  sizeBytes,
			MinKey:     minKey,
			MaxKey:     maxKey,
			MaxSeq:     maxSeq,
			EntryCount: entryCount,
		})
	}
	if pos != payloadEnd {
		return manifestState{}, fmt.Errorf("%w: trailing manifest bytes", ErrCorruptManifest)
	}
	return st, nil
}

// DecodeManifestForFuzz exposes manifest decoding for native fuzz tests.
func DecodeManifestForFuzz(raw []byte) error {
	_, err := decodeManifest(raw)
	return err
}
