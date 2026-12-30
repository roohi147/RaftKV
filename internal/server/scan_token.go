package server

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/fnv"
)

const (
	scanTokenVersion  byte = 1
	maxScanTokenBytes int  = 4096
)

var (
	errInvalidScanToken = errors.New("invalid pagination token")
	scanTokenCastagnoli = crc32.MakeTable(crc32.Castagnoli)
)

type scanToken struct {
	Version    byte
	Reverse    bool
	Consistent bool
	ReadIndex  uint64
	SnapID     uint64
	RangeHash  uint64
	LastKey    string
}

func computeScanRangeHash(op, start, end, prefix string, reverse, consistent bool) uint64 {
	h := fnv.New64a()
	writePart := func(s string) {
		var l [4]byte
		binary.LittleEndian.PutUint32(l[:], uint32(len(s))) //nolint:gosec // key lengths bounded
		_, _ = h.Write(l[:])
		_, _ = h.Write([]byte(s))
	}
	writePart(op)
	writePart(start)
	writePart(end)
	writePart(prefix)
	var flags [2]byte
	if reverse {
		flags[0] = 1
	}
	if consistent {
		flags[1] = 1
	}
	_, _ = h.Write(flags[:])
	return h.Sum64()
}

func encodeScanToken(tok scanToken) string {
	keyBytes := []byte(tok.LastKey)
	// v(1) + flags(1) + readIdx(8) + snapID(8) + rangeHash(8) + keyLen(4) + key + crc(4)
	buf := make([]byte, 1+1+8+8+8+4+len(keyBytes)+4)
	buf[0] = scanTokenVersion
	var flags byte
	if tok.Reverse {
		flags |= 1 << 0
	}
	if tok.Consistent {
		flags |= 1 << 1
	}
	buf[1] = flags
	binary.LittleEndian.PutUint64(buf[2:10], tok.ReadIndex)
	binary.LittleEndian.PutUint64(buf[10:18], tok.SnapID)
	binary.LittleEndian.PutUint64(buf[18:26], tok.RangeHash)
	binary.LittleEndian.PutUint32(buf[26:30], uint32(len(keyBytes))) //nolint:gosec // bounded
	copy(buf[30:30+len(keyBytes)], keyBytes)
	crcOff := 30 + len(keyBytes)
	sum := crc32.Checksum(buf[:crcOff], scanTokenCastagnoli)
	binary.LittleEndian.PutUint32(buf[crcOff:], sum)
	return base64.RawURLEncoding.EncodeToString(buf)
}

func decodeScanToken(raw string) (scanToken, error) {
	if raw == "" || len(raw) > maxScanTokenBytes {
		return scanToken{}, errInvalidScanToken
	}
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return scanToken{}, fmt.Errorf("%w: %w", errInvalidScanToken, err)
	}
	const minLen = 30 + 4
	if len(data) < minLen {
		return scanToken{}, errInvalidScanToken
	}
	if data[0] != scanTokenVersion {
		return scanToken{}, errInvalidScanToken
	}
	crcOff := len(data) - 4
	want := binary.LittleEndian.Uint32(data[crcOff:])
	if got := crc32.Checksum(data[:crcOff], scanTokenCastagnoli); got != want {
		return scanToken{}, errInvalidScanToken
	}
	keyLen := binary.LittleEndian.Uint32(data[26:30])
	if int(keyLen) == 0 || int(keyLen) != crcOff-30 {
		return scanToken{}, errInvalidScanToken
	}
	flags := data[1]
	return scanToken{
		Version:    data[0],
		Reverse:    (flags & (1 << 0)) != 0,
		Consistent: (flags & (1 << 1)) != 0,
		ReadIndex:  binary.LittleEndian.Uint64(data[2:10]),
		SnapID:     binary.LittleEndian.Uint64(data[10:18]),
		RangeHash:  binary.LittleEndian.Uint64(data[18:26]),
		LastKey:    string(data[30:crcOff]),
	}, nil
}

// DecodeScanTokenForFuzz exposes pagination token decoding for native fuzz tests.
func DecodeScanTokenForFuzz(token string) error {
	_, err := decodeScanToken(token)
	return err
}
