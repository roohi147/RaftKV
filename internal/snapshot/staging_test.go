package snapshot

import (
	"bytes"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStagingStoreResumeDuplicatesCorruptionAndQuota(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	payload := bytes.Repeat([]byte("ABCDEF0123456789"), 64) // 1024 bytes
	totalCRC := crc32.Checksum(payload, castagnoliTable)
	xferID := "xfer-42-2-1234abcd"

	st, err := NewStagingStore(dir, 2048, 5*time.Minute, nil)
	require.NoError(t, err)

	off, err := st.BeginOrResume(StagingMeta{
		TransferID:  xferID,
		LeaderID:    "n1",
		Term:        2,
		Index:       42,
		SnapTerm:    2,
		TotalBytes:  uint64(len(payload)),
		TotalCRC32C: totalCRC,
		Membership:  []Member{{ID: "n1", RaftAddr: "127.0.0.1:7001", Role: MemberVoter}},
	})
	require.NoError(t, err)
	require.Equal(t, uint64(0), off)

	// Stage first 512 bytes.
	c0 := payload[:512]
	off, err = st.AppendChunk(xferID, 0, 0, crc32.Checksum(c0, castagnoliTable), c0)
	require.NoError(t, err)
	require.Equal(t, uint64(512), off)

	// Duplicate chunk at offset 0 succeeds idempotently.
	off, err = st.AppendChunk(xferID, 0, 0, crc32.Checksum(c0, castagnoliTable), c0)
	require.NoError(t, err)
	require.Equal(t, uint64(512), off)

	// Conflicting duplicate chunk rejected.
	badDup := append([]byte(nil), c0...)
	badDup[0] ^= 0xff
	_, err = st.AppendChunk(xferID, 0, 0, crc32.Checksum(badDup, castagnoliTable), badDup)
	require.ErrorIs(t, err, ErrTransferMismatch)

	// Corrupt chunk CRC rejected.
	_, err = st.AppendChunk(xferID, 1, 512, 0xdeadbeef, payload[512:])
	require.ErrorIs(t, err, ErrCorruptChunk)

	// Out-of-order offset rejected.
	_, err = st.AppendChunk(xferID, 2, 768, crc32.Checksum(payload[768:], castagnoliTable), payload[768:])
	require.ErrorIs(t, err, ErrUnexpectedOffset)

	// Simulate crash leaving extra torn bytes in .part beyond persisted .meta AcceptedOffset (512).
	partPath := filepath.Clean(filepath.Join(dir, "xfer-"+xferID+".part"))
	f, err := os.OpenFile(partPath, os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec // test temp dir
	require.NoError(t, err)
	_, err = f.Write([]byte("torn-trailing-garbage"))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	// Reopen staging store and confirm progress resumes cleanly at offset 512.
	st2, err := NewStagingStore(dir, 2048, 5*time.Minute, nil)
	require.NoError(t, err)
	resumedOff, exists, err := st2.Status(xferID, 42, 2, uint64(len(payload)), totalCRC)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, uint64(512), resumedOff)

	// Mismatched metadata (wrong totalCRC) returns exists=false cleanly.
	_, existsMismatch, err := st2.Status(xferID, 42, 2, uint64(len(payload)), totalCRC^1)
	require.NoError(t, err)
	require.False(t, existsMismatch)

	// Finish remaining bytes.
	c1 := payload[512:]
	off, err = st2.AppendChunk(xferID, 1, 512, crc32.Checksum(c1, castagnoliTable), c1)
	require.NoError(t, err)
	require.Equal(t, uint64(len(payload)), off)

	assembled, meta, err := st2.Finalize(xferID)
	require.NoError(t, err)
	require.Equal(t, payload, assembled)
	require.Equal(t, uint64(42), meta.Index)

	st2.Complete(xferID)
	_, existsAfter, err := st2.Status(xferID, 42, 2, uint64(len(payload)), totalCRC)
	require.NoError(t, err)
	require.False(t, existsAfter)

	// Overall snapshot CRC mismatch on Finalize rejected cleanly.
	_, err = st2.BeginOrResume(StagingMeta{
		TransferID:  "xfer-badcrc",
		Index:       43,
		SnapTerm:    2,
		TotalBytes:  uint64(len(c0)),
		TotalCRC32C: crc32.Checksum(c0, castagnoliTable) ^ 0x1,
	})
	require.NoError(t, err)
	_, err = st2.AppendChunk("xfer-badcrc", 0, 0, crc32.Checksum(c0, castagnoliTable), c0)
	require.NoError(t, err)
	_, _, err = st2.Finalize("xfer-badcrc")
	require.ErrorIs(t, err, ErrCorruptSnapshot)

	// Quota exceeded check.
	_, err = st2.BeginOrResume(StagingMeta{
		TransferID:  "xfer-too-big",
		Index:       44,
		SnapTerm:    2,
		TotalBytes:  4096,
		TotalCRC32C: 1,
	})
	require.ErrorIs(t, err, ErrStagingQuotaExceeded)
}

func FuzzDecodeStagingMeta(f *testing.F) {
	raw, err := EncodeStagingMeta(StagingMeta{
		TransferID:  "xfer-1-1-deadbeef",
		LeaderID:    "n1",
		Term:        1,
		Index:       1,
		SnapTerm:    1,
		TotalBytes:  1024,
		TotalCRC32C: 0xdeadbeef,
	})
	require.NoError(f, err)
	f.Add(raw)
	f.Fuzz(func(_ *testing.T, data []byte) {
		if _, err := DecodeStagingMeta(data); err != nil {
			return
		}
	})
}
