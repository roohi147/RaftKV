package server

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/kv"
	"github.com/roohi147/raftkv/internal/raft"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/wal"
)

func freeRuntimeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	return addr
}

func TestHandleApplyMsgIgnoresStaleSnapshot(t *testing.T) {
	t.Parallel()

	newerStore := kv.NewStore()
	newerStore.Apply(kv.Command{Type: kv.CmdPut, Key: "k", Value: []byte("newer"), TimestampUnixNano: 20})

	staleStore := kv.NewStore()
	staleStore.Apply(kv.Command{Type: kv.CmdPut, Key: "k", Value: []byte("stale"), TimestampUnixNano: 10})
	staleBody, err := staleStore.Snapshot()
	require.NoError(t, err)

	rt := &NodeRuntime{
		store:         newerStore,
		appliedIdx:    10,
		applyWaiters:  make(map[uint64]applyWaiter),
		recentApplied: make(map[uint64]applyOutcome),
	}

	// Snapshot at index <= rt.appliedIdx must be ignored without rolling back KV state.
	rt.handleApplyMsg(raft.ApplyMsg{
		SnapshotValid: true,
		Snapshot: snapshot.Snapshot{
			Header: snapshot.Header{Index: 7, Term: 1},
			Body:   staleBody,
		},
	})

	val, found := rt.store.Get("k")
	require.True(t, found)
	require.Equal(t, []byte("newer"), val)
	require.Equal(t, uint64(10), rt.appliedIdx)

	// Strictly newer snapshot at index > rt.appliedIdx applies normally.
	rt.handleApplyMsg(raft.ApplyMsg{
		SnapshotValid: true,
		Snapshot: snapshot.Snapshot{
			Header: snapshot.Header{Index: 12, Term: 2},
			Body:   staleBody,
		},
	})
	val2, found2 := rt.store.Get("k")
	require.True(t, found2)
	require.Equal(t, []byte("stale"), val2)
	require.Equal(t, uint64(12), rt.appliedIdx)

	// Command at index <= wal.EntryNormal verify no regression.
	cmdBytes, err := kv.EncodeCommand(kv.Command{Type: kv.CmdPut, Key: "k2", Value: []byte("v2")})
	require.NoError(t, err)
	rt.handleApplyMsg(raft.ApplyMsg{
		CommandValid: true,
		CommandIndex: 13,
		CommandTerm:  2,
		CommandKind:  wal.EntryNormal,
		Command:      cmdBytes,
	})
	v2, ok := rt.store.Get("k2")
	require.True(t, ok)
	require.Equal(t, []byte("v2"), v2)
}

func TestLeaderHintPopulatedFromClientPeersConfig(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	raftAddrs := make(map[string]string, 3)
	clientAddrs := make(map[string]string, 3)
	adminAddrs := make(map[string]string, 3)
	for _, id := range ids {
		raftAddrs[id] = freeRuntimeAddr(t)
		clientAddrs[id] = freeRuntimeAddr(t)
		adminAddrs[id] = freeRuntimeAddr(t)
	}
	peersCSV := fmt.Sprintf("n1=%s,n2=%s,n3=%s", raftAddrs["n1"], raftAddrs["n2"], raftAddrs["n3"])
	clientPeersCSV := fmt.Sprintf("n1=%s,n2=%s,n3=%s", clientAddrs["n1"], clientAddrs["n2"], clientAddrs["n3"])

	rootDir := t.TempDir()
	nodes := make(map[string]*NodeRuntime, 3)
	for _, id := range ids {
		cfg, err := config.Load([]string{
			"--node-id", id,
			"--raft-addr", raftAddrs[id],
			"--client-addr", clientAddrs[id],
			"--admin-addr", adminAddrs[id],
			"--peers", peersCSV,
			"--client-peers", clientPeersCSV,
			"--data-dir", filepath.Join(rootDir, id),
			"--bootstrap",
			"--heartbeat-interval", "35ms",
			"--election-timeout-min", "200ms",
			"--election-timeout-max", "400ms",
			"--raft-rpc-timeout", "100ms",
			"--fsync", "batch",
			"--insecure-dev",
			"--log-level", "warn",
		}, nil)
		require.NoError(t, err)

		// Notice RuntimeOptions.ClientAddrs is intentionally omitted; must use --client-peers.
		rt, err := NewNodeRuntime(RuntimeOptions{Config: cfg})
		require.NoError(t, err)
		require.NoError(t, rt.Start())
		nodes[id] = rt
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			require.NoError(t, rt.Stop(ctx))
		})
	}

	var leaderID string
	require.Eventually(t, func() bool {
		for _, id := range ids {
			st, err := nodes[id].RaftNode().Status(context.Background())
			if err == nil && st.Role == raft.RoleLeader {
				leaderID = id
				return true
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond)

	var followerID string
	for _, id := range ids {
		if id != leaderID {
			followerID = id
			break
		}
	}

	conn, err := grpc.NewClient(clientAddrs[followerID], grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	_, err = raftkvv1.NewKVServiceClient(conn).Put(context.Background(), &raftkvv1.PutRequest{
		Key:   "redirect-test",
		Value: []byte("1"),
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	var hint *raftkvv1.LeaderHint
	for _, d := range status.Convert(err).Details() {
		if h, ok := d.(*raftkvv1.LeaderHint); ok {
			hint = h
		}
	}
	require.NotNil(t, hint)
	require.Equal(t, leaderID, hint.GetLeaderId())
	require.Equal(t, clientAddrs[leaderID], hint.GetLeaderClientAddr())
}

func TestNonBootstrapNodeStartsPassiveUntilJoined(t *testing.T) {
	// Single fresh node with --bootstrap=false must start as non-voting learner and NOT self-elect.
	rAddr := freeRuntimeAddr(t)
	cAddr := freeRuntimeAddr(t)
	aAddr := freeRuntimeAddr(t)
	dataDir := t.TempDir()

	cfg, err := config.Load([]string{
		"--node-id", "n4",
		"--raft-addr", rAddr,
		"--client-addr", cAddr,
		"--admin-addr", aAddr,
		"--data-dir", dataDir,
		"--heartbeat-interval", "25ms",
		"--election-timeout-min", "140ms",
		"--election-timeout-max", "280ms",
		"--fsync", "batch",
		"--insecure-dev",
		"--log-level", "warn",
	}, nil)
	require.NoError(t, err)
	require.False(t, cfg.Bootstrap)

	rt, err := NewNodeRuntime(RuntimeOptions{Config: cfg})
	require.NoError(t, err)
	require.NoError(t, rt.Start())

	time.Sleep(350 * time.Millisecond)
	st, err := rt.RaftNode().Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, raft.RoleFollower, st.Role)
	require.Equal(t, snapshot.MemberLearner, st.Members[0].Role)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, rt.Stop(ctx))
}

func TestMeasureApplyWorkerDelayDuringSnapshot(t *testing.T) {
	rAddr := freeRuntimeAddr(t)
	cAddr := freeRuntimeAddr(t)
	aAddr := freeRuntimeAddr(t)
	dataDir := t.TempDir()

	cfg, err := config.Load([]string{
		"--node-id", "n1",
		"--raft-addr", rAddr,
		"--client-addr", cAddr,
		"--admin-addr", aAddr,
		"--peers", "n1=" + rAddr,
		"--data-dir", dataDir,
		"--bootstrap",
		"--heartbeat-interval", "25ms",
		"--election-timeout-min", "140ms",
		"--election-timeout-max", "280ms",
		"--snapshot-threshold", "20",
		"--fsync", "always",
		"--insecure-dev",
		"--log-level", "warn",
	}, nil)
	require.NoError(t, err)

	rt, err := NewNodeRuntime(RuntimeOptions{Config: cfg})
	require.NoError(t, err)
	require.NoError(t, rt.Start())
	defer func() {
		sCtx, sCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer sCancel()
		require.NoError(t, rt.Stop(sCtx))
	}()

	require.Eventually(t, func() bool {
		st, sErr := rt.RaftNode().Status(context.Background())
		return sErr == nil && st.Role == raft.RoleLeader
	}, 3*time.Second, 15*time.Millisecond)

	conn, err := grpc.NewClient(cAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(16*1024*1024), grpc.MaxCallRecvMsgSize(16*1024*1024)))
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	kvClient := raftkvv1.NewKVServiceClient(conn)

	bigVal := bytes.Repeat([]byte("A"), 512*1024)
	var preDur time.Duration
	// NoOp is index 1, so Put 1..18 reach appliedIdx 19 cleanly below threshold 20.
	for i := range 18 {
		start := time.Now()
		_, pErr := kvClient.Put(context.Background(), &raftkvv1.PutRequest{
			Key:   fmt.Sprintf("k-%02d", i),
			Value: bigVal,
		})
		require.NoError(t, pErr)
		preDur += time.Since(start)
	}
	avgPre := preDur / 18

	// Trigger entry 20 (sinceSnap == 20): handleApplyMsg resolves waiter for k-trigger first,
	// then immediately blocks applyWorker while encoding ~9.5 MiB state + waiting for SaveSnapshot.
	tStart := time.Now()
	_, err = kvClient.Put(context.Background(), &raftkvv1.PutRequest{
		Key:   "k-trigger",
		Value: bigVal,
	})
	require.NoError(t, err)
	triggerPutDur := time.Since(tStart)

	// Immediately issue the next Put so it queues behind applyWorker's Snapshot encode+save!
	postStart := time.Now()
	_, err = kvClient.Put(context.Background(), &raftkvv1.PutRequest{
		Key:   "k-after",
		Value: []byte("small"),
	})
	require.NoError(t, err)
	postPutDuringSnapDur := time.Since(postStart)

	snapStart := time.Now()
	body, snapErr := rt.Store().Snapshot()
	require.NoError(t, snapErr)
	encodeDur := time.Since(snapStart)

	t.Logf("applyWorker measurement (~%d MiB state): avg_pre_put=%s trigger_put=%s next_put_stalled_behind_snapshot=%s store_encode=%s",
		len(body)/(1024*1024), avgPre, triggerPutDur, postPutDuringSnapDur, encodeDur)
}

func TestManualSnapshotAndBackupConsistentUnderConcurrentCAS(t *testing.T) {
	rAddr := freeRuntimeAddr(t)
	cAddr := freeRuntimeAddr(t)
	aAddr := freeRuntimeAddr(t)
	dataDir := t.TempDir()

	cfg, err := config.Load([]string{
		"--node-id", "n1",
		"--raft-addr", rAddr,
		"--client-addr", cAddr,
		"--admin-addr", aAddr,
		"--peers", "n1=" + rAddr,
		"--data-dir", dataDir,
		"--bootstrap",
		"--heartbeat-interval", "25ms",
		"--election-timeout-min", "140ms",
		"--election-timeout-max", "280ms",
		"--snapshot-threshold", "1000000",
		"--snapshot-retain", "500",
		"--fsync", "batch",
		"--insecure-dev",
		"--log-level", "warn",
	}, nil)
	require.NoError(t, err)

	rt, err := NewNodeRuntime(RuntimeOptions{Config: cfg})
	require.NoError(t, err)
	require.NoError(t, rt.Start())
	stopped := false
	defer func() {
		if !stopped {
			sCtx, sCancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer sCancel()
			require.NoError(t, rt.Stop(sCtx))
		}
	}()

	require.Eventually(t, func() bool {
		st, sErr := rt.RaftNode().Status(context.Background())
		return sErr == nil && st.Role == raft.RoleLeader
	}, 3*time.Second, 15*time.Millisecond)

	conn, err := grpc.NewClient(cAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	kvClient := raftkvv1.NewKVServiceClient(conn)
	adminClient := raftkvv1.NewAdminServiceClient(conn)

	// Pre-populate keys so Snapshot() encoding overlaps applyWorker windows cleanly.
	for i := range 64 {
		_, err = kvClient.Put(context.Background(), &raftkvv1.PutRequest{
			Key:   fmt.Sprintf("seed-%03d", i),
			Value: bytes.Repeat([]byte("s"), 512),
		})
		require.NoError(t, err)
	}

	const numWriters = 6
	for w := range numWriters {
		casKey := fmt.Sprintf("cas-seq-%d", w)
		_, err = kvClient.Put(context.Background(), &raftkvv1.PutRequest{
			Key:   casKey,
			Value: []byte("0"),
		})
		require.NoError(t, err)
	}

	var (
		wg        sync.WaitGroup
		stopWrite atomic.Bool
		backupMu  sync.Mutex
		backups   []snapshot.Snapshot
		writeErrs []error
	)

	// Concurrent writers: each runs sessionless CAS increments ("0" -> "1" -> ...) + Put
	// so replaying any snapshot's WAL past its true state changes the KV value.
	for w := range numWriters {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			casKey := fmt.Sprintf("cas-seq-%d", id)
			cur := 0
			for i := 0; !stopWrite.Load() && i < 400; i++ {
				if i%3 == 0 {
					next := cur + 1
					res, cErr := kvClient.CompareAndSwap(context.Background(), &raftkvv1.CompareAndSwapRequest{
						Key:             casKey,
						ExpectedValue:   []byte(fmt.Sprintf("%d", cur)),
						ExpectedPresent: true,
						NewValue:        []byte(fmt.Sprintf("%d", next)),
						// Explicitly omit ClientId and Seq: sessionless CAS.
					})
					if cErr != nil {
						backupMu.Lock()
						writeErrs = append(writeErrs, cErr)
						backupMu.Unlock()
						return
					}
					if res.GetSwapped() {
						cur = next
					}
					continue
				}
				_, pErr := kvClient.Put(context.Background(), &raftkvv1.PutRequest{
					Key:   fmt.Sprintf("w-%d-k-%d", id, i%8),
					Value: []byte(fmt.Sprintf("v-%d-%d", id, i)),
				})
				if pErr != nil {
					backupMu.Lock()
					writeErrs = append(writeErrs, pErr)
					backupMu.Unlock()
					return
				}
			}
		}(w)
	}

	// Snapshotter 1: continuously triggers manual snapshots via AdminService.TriggerSnapshot.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 120 {
			_, tErr := adminClient.TriggerSnapshot(context.Background(), &raftkvv1.TriggerSnapshotRequest{})
			if tErr != nil && status.Code(tErr) != codes.Aborted && status.Code(tErr) != codes.InvalidArgument {
				backupMu.Lock()
				writeErrs = append(writeErrs, tErr)
				backupMu.Unlock()
				return
			}
		}
		stopWrite.Store(true)
	}()

	// Snapshotter 2: continuously takes consistentBackupSnapshot concurrently with writes.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stopWrite.Load() {
			bSnap, bErr := rt.consistentBackupSnapshot(context.Background())
			if bErr != nil {
				backupMu.Lock()
				writeErrs = append(writeErrs, bErr)
				backupMu.Unlock()
				return
			}
			backupMu.Lock()
			backups = append(backups, bSnap)
			backupMu.Unlock()
		}
	}()

	wg.Wait()
	require.Empty(t, writeErrs)

	sCtx, sCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer sCancel()
	require.NoError(t, rt.Stop(sCtx))
	stopped = true

	// Load all snapshots saved to disk and the complete WAL log.
	snapPaths, err := rt.snapStore.List()
	require.NoError(t, err)
	require.NotEmpty(t, snapPaths, "expected TriggerSnapshot to persist at least one snapshot")

	var allSnaps []snapshot.Snapshot
	for _, p := range snapPaths {
		sp, lErr := snapshot.LoadFile(p)
		require.NoError(t, lErr)
		allSnaps = append(allSnaps, sp)
	}
	allSnaps = append(allSnaps, backups...)

	w, recState, err := wal.Open(wal.Options{
		Dir:         filepath.Join(dataDir, "wal"),
		SegmentSize: cfg.WALSegmentSize,
		SyncPolicy:  wal.SyncAlways,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, w.Close()) }()
	require.NotEmpty(t, recState.Entries)
	require.Equal(t, uint64(1), recState.Entries[0].Index, "WAL must retain entries from index 1 for full replay")

	initMembers := []snapshot.Member{{
		ID:       "n1",
		RaftAddr: rAddr,
		Role:     snapshot.MemberVoter,
	}}

	// Verify EVERY manual snapshot and backup snapshot matches replaying the WAL up to exact snap.Header.Index.
	for _, sp := range allSnaps {
		replay := kv.NewStore()
		replay.SetMembership(initMembers)
		for _, entry := range recState.Entries {
			if entry.Index > sp.Header.Index {
				break
			}
			if entry.Kind == wal.EntryNormal && len(entry.Data) > 0 {
				cmd, decErr := kv.DecodeCommand(entry.Data)
				require.NoError(t, decErr)
				_ = replay.Apply(cmd)
			}
		}
		expectedBody, snapErr := replay.Snapshot()
		require.NoError(t, snapErr)

		if !bytes.Equal(expectedBody, sp.Body) {
			snapKV := kv.NewStore()
			require.NoError(t, snapKV.Restore(sp.Body))
			gotVal, _ := snapKV.Get("cas-seq-0")
			wantVal, _ := replay.Get("cas-seq-0")
			t.Fatalf("snapshot index %d mismatch vs exact WAL replay (cas-seq-0 got=%q want=%q)", sp.Header.Index, string(gotVal), string(wantVal))
		}
	}
}
