package server

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/kv"
	"github.com/roohi147/raftkv/internal/testutil"
)

func TestScanTokenCodecAndValidation(t *testing.T) {
	t.Parallel()

	tok := scanToken{
		Version:    scanTokenVersion,
		Reverse:    true,
		Consistent: true,
		ReadIndex:  42,
		SnapID:     7,
		RangeHash:  computeScanRangeHash("scan", "a", "z", "", true, true),
		LastKey:    "k-123",
	}
	encoded := encodeScanToken(tok)
	decoded, err := decodeScanToken(encoded)
	require.NoError(t, err)
	require.Equal(t, tok, decoded)

	require.NoError(t, DecodeScanTokenForFuzz(encoded))
	require.Error(t, DecodeScanTokenForFuzz(""))
	require.Error(t, DecodeScanTokenForFuzz("not-base64!@#"))
	require.Error(t, DecodeScanTokenForFuzz(strings.Repeat("A", maxScanTokenBytes+1)))

	// Flip a character inside the encoded token -> CRC mismatch.
	tampered := []byte(encoded)
	tampered[len(tampered)-2] ^= 0x01
	require.Error(t, decodeScanTokenErr(string(tampered)))
}

func decodeScanTokenErr(s string) error {
	_, err := decodeScanToken(s)
	return err
}

func startSingleNodeRuntime(t *testing.T, engine string) *NodeRuntime {
	t.Helper()
	raftAddr := testutil.FreeAddr(t)
	clientAddr := testutil.FreeAddr(t)
	adminAddr := testutil.FreeAddr(t)

	cfg := config.Default()
	cfg.NodeID = "n1"
	cfg.RaftAddr = raftAddr
	cfg.ClientAddr = clientAddr
	cfg.AdminAddr = adminAddr
	cfg.Peers = []string{"n1=" + raftAddr}
	cfg.DataDir = filepath.Join(t.TempDir(), "n1")
	cfg.Bootstrap = true
	cfg.HeartbeatInterval = 30 * time.Millisecond
	cfg.ElectionTimeoutMin = 160 * time.Millisecond
	cfg.ElectionTimeoutMax = 320 * time.Millisecond
	cfg.Fsync = "batch"
	cfg.InsecureDev = true
	cfg.TLS.Enabled = false
	cfg.LogLevel = "warn"
	cfg.StorageEngine = engine
	cfg.LSMMemtableBytes = 1024
	cfg.LSMCompactionTrigger = 2
	require.NoError(t, cfg.Validate())

	rt, err := NewNodeRuntime(RuntimeOptions{Config: cfg})
	require.NoError(t, err)
	require.NoError(t, rt.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, rt.Stop(ctx))
	})

	require.Eventually(t, func() bool {
		st, serr := rt.RaftNode().Status(context.Background())
		return serr == nil && st.Role.String() == "leader"
	}, 3*time.Second, 15*time.Millisecond)
	return rt
}

func TestKVServiceScanRangePrefixPaginationAndErrors(t *testing.T) {
	t.Parallel()
	rt := startSingleNodeRuntime(t, "lsm")
	svc := &kvServiceServer{rt: rt}

	for _, k := range []string{"user:01", "user:02", "user:03", "user:04", "user:05", "other:01"} {
		_, err := rt.proposeAndApply(context.Background(), kv.Command{
			Type:  kv.CmdPut,
			Key:   k,
			Value: []byte("val-" + k),
		})
		require.NoError(t, err)
	}

	// Inclusive start "user:02", exclusive end "user:05" -> 02, 03, 04 paginated by 2.
	p1, err := svc.Scan(context.Background(), &raftkvv1.ScanRequest{
		StartKey: "user:02",
		EndKey:   "user:05",
		Limit:    2,
	})
	require.NoError(t, err)
	require.True(t, p1.GetHasMore())
	require.NotEmpty(t, p1.GetNextCursor())
	require.Greater(t, p1.GetReadIndex(), uint64(0))
	require.Len(t, p1.GetItems(), 2)
	require.Equal(t, "user:02", p1.GetItems()[0].GetKey())
	require.Equal(t, "user:03", p1.GetItems()[1].GetKey())

	p2, err := svc.Scan(context.Background(), &raftkvv1.ScanRequest{
		StartKey: "user:02",
		EndKey:   "user:05",
		Limit:    2,
		Cursor:   p1.GetNextCursor(),
	})
	require.NoError(t, err)
	require.False(t, p2.GetHasMore())
	require.Empty(t, p2.GetNextCursor())
	require.Len(t, p2.GetItems(), 1)
	require.Equal(t, "user:04", p2.GetItems()[0].GetKey())

	// Using a token for a mismatched range must fail with InvalidArgument.
	_, err = svc.Scan(context.Background(), &raftkvv1.ScanRequest{
		StartKey: "user:01",
		EndKey:   "user:05",
		Limit:    2,
		Cursor:   p1.GetNextCursor(),
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Corrupt token rejected cleanly.
	_, err = svc.ScanPrefix(context.Background(), &raftkvv1.ScanPrefixRequest{
		Prefix: "user:",
		Cursor: "tampered-token",
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Excessive limit / max_bytes rejected.
	_, err = svc.Scan(context.Background(), &raftkvv1.ScanRequest{Limit: maxScanLimit + 1})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = svc.Scan(context.Background(), &raftkvv1.ScanRequest{MaxBytes: uint32(rt.cfg.ClientGRPCMaxMessageBytes())}) //nolint:gosec // bounded test size
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Reverse prefix scan with max_bytes pagination (each item is 7+11 = 18 bytes).
	rp1, err := svc.ScanPrefix(context.Background(), &raftkvv1.ScanPrefixRequest{
		Prefix:   "user:",
		MaxBytes: 40, // 2 items = 36 bytes <= 40; 3rd would be 54 bytes
		Reverse:  true,
	})
	require.NoError(t, err)
	require.True(t, rp1.GetHasMore())
	require.Len(t, rp1.GetItems(), 2)
	require.Equal(t, "user:05", rp1.GetItems()[0].GetKey())
	require.Equal(t, "user:04", rp1.GetItems()[1].GetKey())

	var revKeys []string
	for _, it := range rp1.GetItems() {
		revKeys = append(revKeys, it.GetKey())
	}
	cur := rp1.GetNextCursor()
	for cur != "" {
		nextPage, nerr := svc.ScanPrefix(context.Background(), &raftkvv1.ScanPrefixRequest{
			Prefix:   "user:",
			MaxBytes: 40,
			Reverse:  true,
			Cursor:   cur,
		})
		require.NoError(t, nerr)
		for _, it := range nextPage.GetItems() {
			revKeys = append(revKeys, it.GetKey())
		}
		cur = nextPage.GetNextCursor()
	}
	require.Equal(t, []string{"user:05", "user:04", "user:03", "user:02", "user:01"}, revKeys)
}

func TestKVServiceScanConsistentSnapshotAcrossWrites(t *testing.T) {
	t.Parallel()
	rt := startSingleNodeRuntime(t, "lsm")
	svc := &kvServiceServer{rt: rt}

	for i := range 6 {
		_, err := rt.proposeAndApply(context.Background(), kv.Command{
			Type:  kv.CmdPut,
			Key:   fmt.Sprintf("k-%02d", i*2),
			Value: []byte("v1"),
		})
		require.NoError(t, err)
	}

	// Start pinned consistent snapshot scan (limit 2).
	p1, err := svc.ScanPrefix(context.Background(), &raftkvv1.ScanPrefixRequest{
		Prefix:             "k-",
		Limit:              2,
		ConsistentSnapshot: true,
	})
	require.NoError(t, err)
	require.True(t, p1.GetHasMore())
	snapReadIdx := p1.GetReadIndex()

	// Mutate later keys and insert new key inside range after page 1.
	_, err = rt.proposeAndApply(context.Background(), kv.Command{Type: kv.CmdPut, Key: "k-03", Value: []byte("phantom")})
	require.NoError(t, err)
	_, err = rt.proposeAndApply(context.Background(), kv.Command{Type: kv.CmdPut, Key: "k-08", Value: []byte("v2")})
	require.NoError(t, err)
	_, err = rt.proposeAndApply(context.Background(), kv.Command{Type: kv.CmdDelete, Key: "k-10"})
	require.NoError(t, err)

	var got []string
	for _, it := range p1.GetItems() {
		got = append(got, fmt.Sprintf("%s=%s", it.GetKey(), string(it.GetValue())))
	}
	cur := p1.GetNextCursor()
	for cur != "" {
		page, perr := svc.ScanPrefix(context.Background(), &raftkvv1.ScanPrefixRequest{
			Prefix:             "k-",
			Limit:              2,
			Cursor:             cur,
			ConsistentSnapshot: true,
		})
		require.NoError(t, perr)
		require.Equal(t, snapReadIdx, page.GetReadIndex())
		for _, it := range page.GetItems() {
			got = append(got, fmt.Sprintf("%s=%s", it.GetKey(), string(it.GetValue())))
		}
		cur = page.GetNextCursor()
	}

	require.Equal(t, []string{
		"k-00=v1", "k-02=v1", "k-04=v1", "k-06=v1", "k-08=v1", "k-10=v1",
	}, got)

	// Final page must have released the server-side snapshot session cleanly.
	rt.scanSnapMu.Lock()
	remaining := len(rt.scanSnaps)
	rt.scanSnapMu.Unlock()
	require.Equal(t, 0, remaining)
}

func FuzzDecodeScanToken(f *testing.F) {
	f.Add(encodeScanToken(scanToken{
		Version:    scanTokenVersion,
		Reverse:    false,
		Consistent: true,
		ReadIndex:  99,
		SnapID:     42,
		RangeHash:  computeScanRangeHash("scan_prefix", "", "", "k-", false, true),
		LastKey:    "k-01",
	}))
	f.Fuzz(func(_ *testing.T, tok string) {
		if _, err := decodeScanToken(tok); err != nil {
			return
		}
	})
}
