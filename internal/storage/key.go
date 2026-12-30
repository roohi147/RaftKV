package storage

import "bytes"

const (
	nsSystem byte = 0x00
	nsUser   byte = 0x01

	entryKindValue  uint8 = 1
	entryKindDelete uint8 = 2
)

type internalEntry struct {
	rawKey []byte
	seq    uint64
	kind   uint8
	value  []byte
}

func encodeRawKey(system bool, key string) []byte {
	out := make([]byte, 1+len(key))
	if system {
		out[0] = nsSystem
	} else {
		out[0] = nsUser
	}
	copy(out[1:], key)
	return out
}

func decodeRawKey(raw []byte) (system bool, key string) {
	if len(raw) == 0 {
		return false, ""
	}
	return raw[0] == nsSystem, string(raw[1:])
}

// compareInternal orders entries by rawKey ascending, then seq descending
// so newer versions of a key always appear first.
func compareInternal(aKey []byte, aSeq uint64, bKey []byte, bSeq uint64) int {
	if cmp := bytes.Compare(aKey, bKey); cmp != 0 {
		return cmp
	}
	if aSeq > bSeq {
		return -1
	}
	if aSeq < bSeq {
		return 1
	}
	return 0
}
