package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
)

var bloomCastagnoli = crc32.MakeTable(crc32.Castagnoli)

// BloomFilter is a compact probabilistic membership filter using double hashing.
// Correctness never relies on positive filter answers; false negatives cannot occur
// for keys inserted before Build.
type BloomFilter struct {
	bits      []byte
	numHashes uint32
}

// NewBloomFilter constructs a Bloom filter sized for expectedKeys and target fpRate.
func NewBloomFilter(keys [][]byte, fpRate float64) *BloomFilter {
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = DefaultBloomFPRate
	}
	n := max(len(keys), 1)
	// Optimal bit count m = -n * ln(p) / (ln(2)^2) and hash count k = (m/n) * ln(2).
	ln2 := math.Ln2
	bitsPerKey := -math.Log(fpRate) / (ln2 * ln2)
	totalBits := max(int(math.Ceil(float64(n)*bitsPerKey)), 64)
	numBytes := (totalBits + 7) / 8
	totalBits = numBytes * 8

	k := int(math.Round((float64(totalBits) / float64(n)) * ln2))
	k = max(k, 1)
	k = min(k, 30)

	bf := &BloomFilter{
		bits:      make([]byte, numBytes),
		numHashes: uint32(k), //nolint:gosec // bounded [1..30]
	}
	for _, key := range keys {
		bf.add(key)
	}
	return bf
}

func (b *BloomFilter) add(key []byte) {
	bitLen := uint64(len(b.bits)) * 8
	h1, h2 := hashPair64(key)
	for i := range uint64(b.numHashes) {
		pos := (h1 + i*h2) % bitLen
		b.bits[pos/8] |= 1 << (pos % 8)
	}
}

// MayContain reports whether key might exist in the SSTable. A false return
// guarantees the key is absent.
func (b *BloomFilter) MayContain(key []byte) bool {
	if b == nil || len(b.bits) == 0 || b.numHashes == 0 {
		return true
	}
	bitLen := uint64(len(b.bits)) * 8
	h1, h2 := hashPair64(key)
	for i := range uint64(b.numHashes) {
		pos := (h1 + i*h2) % bitLen
		if b.bits[pos/8]&(1<<(pos%8)) == 0 {
			return false
		}
	}
	return true
}

// Marshal encodes the Bloom filter with numHashes and a trailing CRC32C checksum.
func (b *BloomFilter) Marshal() []byte {
	out := make([]byte, 4+len(b.bits)+4)
	binary.LittleEndian.PutUint32(out[0:4], b.numHashes)
	copy(out[4:4+len(b.bits)], b.bits)
	sum := crc32.Checksum(out[:4+len(b.bits)], bloomCastagnoli)
	binary.LittleEndian.PutUint32(out[4+len(b.bits):], sum)
	return out
}

// UnmarshalBloomFilter verifies CRC32C and decodes a serialized BloomFilter.
func UnmarshalBloomFilter(raw []byte) (*BloomFilter, error) {
	if len(raw) < 9 {
		return nil, fmt.Errorf("%w: bloom filter too short (%d bytes)", ErrCorruptSSTable, len(raw))
	}
	payloadEnd := len(raw) - 4
	want := binary.LittleEndian.Uint32(raw[payloadEnd:])
	got := crc32.Checksum(raw[:payloadEnd], bloomCastagnoli)
	if got != want {
		return nil, fmt.Errorf("%w: bloom crc32c mismatch (got 0x%08x, want 0x%08x)", ErrCorruptSSTable, got, want)
	}
	numHashes := binary.LittleEndian.Uint32(raw[0:4])
	if numHashes == 0 || numHashes > 64 {
		return nil, fmt.Errorf("%w: invalid bloom hash count %d", ErrCorruptSSTable, numHashes)
	}
	bits := make([]byte, payloadEnd-4)
	copy(bits, raw[4:payloadEnd])
	return &BloomFilter{
		bits:      bits,
		numHashes: numHashes,
	}, nil
}

func hashPair64(key []byte) (uint64, uint64) {
	// Independent FNV-1a and splitmix-style hashes so double hashing spans bitLen cleanly.
	const (
		fnvOffset uint64 = 14695981039346656037
		fnvPrime  uint64 = 1099511628211
	)
	h1 := fnvOffset
	h2 := uint64(0x9e3779b97f4a7c15) ^ uint64(len(key))
	for _, c := range key {
		h1 ^= uint64(c)
		h1 *= fnvPrime
		h2 = (h2 ^ uint64(c)) * 0xbf58476d1ce4e5b9
		h2 ^= h2 >> 27
	}
	h1 ^= h1 >> 33
	h1 *= 0xff51afd7ed558ccd
	h1 ^= h1 >> 33
	h2 = (h2 ^ (h2 >> 30)) * 0x94d049bb133111eb
	h2 ^= h2 >> 31
	if h2 == 0 {
		h2 = 0x517cc1b727220a95
	}
	return h1, h2
}
