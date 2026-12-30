package storage

import "testing"

func FuzzDecodeSSTableBlock(f *testing.F) {
	f.Add([]byte("RKVSST01"))
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0})
	f.Fuzz(func(_ *testing.T, data []byte) {
		if err := DecodeSSTableBlockForFuzz(data); err != nil {
			return
		}
	})
}

func FuzzDecodeSparseIndex(f *testing.F) {
	f.Add(encodeSparseIndex([]sparseIndexEntry{{
		lastKey:     []byte("\x01k"),
		lastSeq:     1,
		blockOffset: 0,
		blockLen:    32,
	}}))
	f.Fuzz(func(_ *testing.T, data []byte) {
		if err := DecodeSparseIndexForFuzz(data); err != nil {
			return
		}
	})
}

func FuzzUnmarshalBloomFilter(f *testing.F) {
	f.Add(NewBloomFilter([][]byte{[]byte("alpha")}, 0.01).Marshal())
	f.Fuzz(func(_ *testing.T, data []byte) {
		if _, err := UnmarshalBloomFilter(data); err != nil {
			return
		}
	})
}

func FuzzDecodeManifest(f *testing.F) {
	f.Add([]byte(manifestMagic))
	f.Fuzz(func(_ *testing.T, data []byte) {
		if err := DecodeManifestForFuzz(data); err != nil {
			return
		}
	})
}
