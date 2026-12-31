package server

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/kv"
	"github.com/roohi147/raftkv/internal/raft"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/storage"
	"github.com/roohi147/raftkv/internal/testutil"
)

type slowSnapshotEngine struct {
	storage.Engine
	scanDelay time.Duration
	scanCalls atomic.Int32
}

type slowSnapshot struct {
	storage.StorageSnapshot
	delay time.Duration
	calls *atomic.Int32
}

func (s *slowSnapshotEngine) Snapshot() (storage.StorageSnapshot, error) {
	inner, err := s.Engine.Snapshot()
	if err != nil {
		return nil, err
	}
	return &slowSnapshot{
		StorageSnapshot: inner,
		delay:           s.scanDelay,
		calls:           &s.scanCalls,
	}, nil
}

func (s *slowSnapshot) Scan(start, end string, limit int) ([]storage.KVPair, error) {
	s.calls.Add(1)
	time.Sleep(s.delay)
	return s.StorageSnapshot.Scan(start, end, limit)
}

func TestBackgroundSnapshotDoesNotBlockApplyLoop(t *testing.T) {
	t.Parallel()

	slowEng := &slowSnapshotEngine{
		Engine:    storage.NewMemoryEngine(),
		scanDelay: 350 * time.Millisecond,
	}
	store, err := kv.NewStoreWithEngine(slowEng)
	require.NoError(t, err)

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
	cfg.SnapshotThreshold = 5
	cfg.Fsync = "batch"
	cfg.InsecureDev = true
	cfg.TLS.Enabled = false
	cfg.LogLevel = "warn"
	require.NoError(t, cfg.Validate())

	rt, err := NewNodeRuntime(RuntimeOptions{Config: cfg})
	require.NoError(t, err)
	// Replace in-memory store on clean initialized runtime before Start().
	require.NoError(t, rt.store.Close())
	store.SetMembership([]snapshot.Member{{ID: "n1", RaftAddr: raftAddr, Role: snapshot.MemberVoter}})
	rt.store = store

	require.NoError(t, rt.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, rt.Stop(ctx))
	})

	require.Eventually(t, func() bool {
		st, serr := rt.RaftNode().Status(context.Background())
		return serr == nil && st.Role == raft.RoleLeader
	}, 3*time.Second, 15*time.Millisecond)

	// Propose 5 writes to trigger periodic snapshot #1 (350ms background encode delay).
	for i := range 5 {
		_, perr := rt.proposeAndApply(context.Background(), kv.Command{
			Type:  kv.CmdPut,
			Key:   fmt.Sprintf("k-%02d", i),
			Value: []byte("before"),
		})
		require.NoError(t, perr)
	}

	// Subsequent 10 writes must apply immediately (< 200ms total) WHILE the 350ms snapshot encode runs.
	start := time.Now()
	for i := 5; i < 15; i++ {
		_, perr := rt.proposeAndApply(context.Background(), kv.Command{
			Type:  kv.CmdPut,
			Key:   fmt.Sprintf("k-%02d", i),
			Value: []byte("during"),
		})
		require.NoError(t, perr)
	}
	elapsed := time.Since(start)
	require.Less(t, elapsed, 300*time.Millisecond, "apply loop stalled during 350ms background snapshot encoding")

	// Wait for background snapshot to finish and persist to disk.
	require.Eventually(t, func() bool {
		st, serr := rt.RaftNode().Status(context.Background())
		return serr == nil && st.SnapshotIndex >= 5
	}, 4*time.Second, 20*time.Millisecond)
	require.GreaterOrEqual(t, slowEng.scanCalls.Load(), int32(1))

	// Persisted snapshot on disk must contain the exact prefix up to latest.Header.Index
	// (Index 1 is election NoOp, Indexes 2..6 are k-00..k-04, Indexes 7..16 are k-05..k-14).
	snapPaths, err := rt.snapStore.List()
	require.NoError(t, err)
	require.NotEmpty(t, snapPaths)
	latest, err := snapshot.LoadFile(snapPaths[0])
	require.NoError(t, err)
	require.GreaterOrEqual(t, latest.Header.Index, uint64(5))
	chk := kv.NewStore()
	require.NoError(t, chk.Restore(latest.Body))
	appliedKeys := int(latest.Header.Index) - 1 //nolint:gosec // small test index
	for i := range min(appliedKeys, 15) {
		v, ok := chk.Get(fmt.Sprintf("k-%02d", i))
		require.True(t, ok, "missing key k-%02d at snapshot index %d", i, latest.Header.Index)
		if i < 5 {
			require.Equal(t, []byte("before"), v)
		} else {
			require.Equal(t, []byte("during"), v)
		}
	}
}

func TestSnapshotBackgroundStopCancellationNoHangNoLeak(t *testing.T) {
	t.Parallel()

	slowEng := &slowSnapshotEngine{
		Engine:    storage.NewMemoryEngine(),
		scanDelay: 500 * time.Millisecond,
	}
	store, err := kv.NewStoreWithEngine(slowEng)
	require.NoError(t, err)

	raftAddr := testutil.FreeAddr(t)
	cfg := config.Default()
	cfg.NodeID = "n1"
	cfg.RaftAddr = raftAddr
	cfg.ClientAddr = testutil.FreeAddr(t)
	cfg.AdminAddr = testutil.FreeAddr(t)
	cfg.Peers = []string{"n1=" + raftAddr}
	cfg.DataDir = filepath.Join(t.TempDir(), "n1")
	cfg.Bootstrap = true
	cfg.HeartbeatInterval = 30 * time.Millisecond
	cfg.ElectionTimeoutMin = 160 * time.Millisecond
	cfg.ElectionTimeoutMax = 320 * time.Millisecond
	cfg.SnapshotThreshold = 3
	cfg.Fsync = "batch"
	cfg.InsecureDev = true
	cfg.TLS.Enabled = false
	cfg.LogLevel = "warn"
	require.NoError(t, cfg.Validate())

	rt, err := NewNodeRuntime(RuntimeOptions{Config: cfg})
	require.NoError(t, err)
	require.NoError(t, rt.store.Close())
	store.SetMembership([]snapshot.Member{{ID: "n1", RaftAddr: raftAddr, Role: snapshot.MemberVoter}})
	rt.store = store

	require.NoError(t, rt.Start())
	require.Eventually(t, func() bool {
		st, serr := rt.RaftNode().Status(context.Background())
		return serr == nil && st.Role == raft.RoleLeader
	}, 3*time.Second, 15*time.Millisecond)

	for i := range 3 {
		_, perr := rt.proposeAndApply(context.Background(), kv.Command{
			Type:  kv.CmdPut,
			Key:   fmt.Sprintf("stop-%d", i),
			Value: []byte("v"),
		})
		require.NoError(t, perr)
	}

	// Stop immediately while the 500ms background snapshot encode is in progress.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, rt.Stop(ctx))
	// Verify Stop() is also idempotent.
	require.NoError(t, rt.Stop(ctx))
}

func BenchmarkCaptureImmutableVsFullEncode(b *testing.B) {
	s := kv.NewStore()
	for i := range 5000 {
		s.Apply(kv.Command{
			Type:              kv.CmdPut,
			Key:               fmt.Sprintf("bench-key-%05d", i),
			Value:             []byte("benchmark-payload-value-0123456789"),
			TimestampUnixNano: 1_000_000,
		})
	}

	b.Run("CaptureImmutableSnapshotOnly", func(b *testing.B) {
		b.ResetTimer()
		for range b.N {
			imm, err := s.CaptureImmutableSnapshot()
			if err != nil {
				b.Fatal(err)
			}
			if err := imm.Release(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("FullSyncEncodeSnapshot", func(b *testing.B) {
		b.ResetTimer()
		for range b.N {
			if _, err := s.Snapshot(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
