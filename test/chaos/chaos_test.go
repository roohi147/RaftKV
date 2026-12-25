package chaos_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/clock"
	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/kv"
	"github.com/roohi147/raftkv/internal/raft"
	"github.com/roohi147/raftkv/internal/server"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/transport"
	"github.com/roohi147/raftkv/internal/wal"
	"github.com/roohi147/raftkv/pkg/client"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func testSeed(t *testing.T) int64 {
	t.Helper()
	if raw := os.Getenv("RAFTKV_SEED"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		require.NoError(t, err)
		t.Logf("using RAFTKV_SEED=%d", v)
		return v
	}
	v := time.Now().UnixNano()
	t.Logf("generated RAFTKV_SEED=%d", v)
	return v
}

type simChaosNode struct {
	id      string
	dir     string
	wal     *wal.WAL
	snaps   *snapshot.Store
	storage *raft.WALStorage
	node    *raft.Node
	store   *kv.Store
	applyCh chan raft.ApplyMsg
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

type chaosFwd struct {
	mu sync.RWMutex
	h  transport.Handler
}

func (f *chaosFwd) set(h transport.Handler) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.h = h
}

func (f *chaosFwd) get() transport.Handler {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.h
}

func (f *chaosFwd) HandleRequestVote(ctx context.Context, r *raftkvv1.RequestVoteRequest) (*raftkvv1.RequestVoteResponse, error) {
	if h := f.get(); h != nil {
		return h.HandleRequestVote(ctx, r)
	}
	return nil, raft.ErrNodeStopped
}

func (f *chaosFwd) HandlePreVote(ctx context.Context, r *raftkvv1.PreVoteRequest) (*raftkvv1.PreVoteResponse, error) {
	if h := f.get(); h != nil {
		return h.HandlePreVote(ctx, r)
	}
	return nil, raft.ErrNodeStopped
}

func (f *chaosFwd) HandleAppendEntries(ctx context.Context, r *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error) {
	if h := f.get(); h != nil {
		return h.HandleAppendEntries(ctx, r)
	}
	return nil, raft.ErrNodeStopped
}

func (f *chaosFwd) HandleInstallSnapshot(ctx context.Context, r *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error) {
	if h := f.get(); h != nil {
		return h.HandleInstallSnapshot(ctx, r)
	}
	return nil, raft.ErrNodeStopped
}

func (f *chaosFwd) HandleTimeoutNow(ctx context.Context, r *raftkvv1.TimeoutNowRequest) (*raftkvv1.TimeoutNowResponse, error) {
	if h := f.get(); h != nil {
		return h.HandleTimeoutNow(ctx, r)
	}
	return nil, raft.ErrNodeStopped
}

func startSimChaosNode(
	t *testing.T,
	id string,
	dir string,
	peers []snapshot.Member,
	net *transport.SimNet,
	seed int64,
) *simChaosNode {
	t.Helper()

	walDir := filepath.Join(dir, "wal")
	snapDir := filepath.Join(dir, "snaps")
	snaps, err := snapshot.NewStore(snapDir, 2, nil)
	require.NoError(t, err)

	w, rec, err := wal.Open(wal.Options{
		Dir:         walDir,
		SegmentSize: 128 * 1024,
		SyncPolicy:  wal.SyncBatch,
		BatchWindow: 2 * time.Millisecond,
	})
	require.NoError(t, err)

	store := kv.NewStore()
	if latestSnap, snapErr := snaps.LoadLatest(); snapErr == nil {
		require.NoError(t, store.Restore(latestSnap.Body))
	}
	store.SetMembership(peers)

	ws, err := raft.NewWALStorage(w, rec, snaps)
	require.NoError(t, err)

	applyCh := make(chan raft.ApplyMsg, 256)
	fwd := &chaosFwd{}
	simT := net.Register(id, fwd)
	for _, p := range peers {
		if p.ID != id {
			simT.AddPeer(p.ID, p.ID)
		}
	}
	rn, err := raft.NewNode(raft.Config{
		ID:                 id,
		Peers:              peers,
		HeartbeatInterval:  25 * time.Millisecond,
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		RPCTimeout:         80 * time.Millisecond,
		MaxAppendEntries:   64,
		MaxInflightAppends: 8,
		Seed:               seed,
		Clock:              clock.NewReal(),
		Transport:          simT,
		Storage:            ws,
		ApplyCh:            applyCh,
	})
	require.NoError(t, err)
	fwd.set(rn)

	sn := &simChaosNode{
		id:      id,
		dir:     dir,
		wal:     w,
		snaps:   snaps,
		storage: ws,
		node:    rn,
		store:   store,
		applyCh: applyCh,
		stopCh:  make(chan struct{}),
	}

	sn.wg.Add(1)
	go func() {
		defer sn.wg.Done()
		for {
			select {
			case <-sn.stopCh:
				return
			case msg := <-sn.applyCh:
				if msg.SnapshotValid {
					if resErr := sn.store.Restore(msg.Snapshot.Body); resErr != nil {
						continue
					}
					continue
				}
				if !msg.CommandValid {
					continue
				}
				if msg.CommandKind == wal.EntryNormal && len(msg.Command) > 0 {
					cmd, decErr := kv.DecodeCommand(msg.Command)
					if decErr == nil {
						sn.store.Apply(cmd)
					}
				}
			}
		}
	}()

	rn.Start()
	return sn
}

func stopSimChaosNode(t *testing.T, sn *simChaosNode) {
	t.Helper()
	if sn == nil {
		return
	}
	sn.node.Stop()
	close(sn.stopCh)
	sn.wg.Wait()
	require.NoError(t, sn.wal.Close())
}

func TestChaosSimNetChurn30s(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)
	rng := rand.New(rand.NewPCG(uint64(seed), uint64(seed)^0x123456789abcdef0)) //nolint:gosec // deterministic chaos PRNG

	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	peers := make([]snapshot.Member, len(ids))
	dirs := make(map[string]string, len(ids))
	for i, id := range ids {
		peers[i] = snapshot.Member{ID: id, Role: snapshot.MemberVoter}
		dirs[id] = filepath.Join(t.TempDir(), id)
	}

	netSim := transport.NewSimNet(seed, clock.NewReal())
	netSim.SetDefaultRule(transport.LinkRule{
		DropRate:    0.05,
		MinDelay:    1 * time.Millisecond,
		MaxDelay:    12 * time.Millisecond,
		ReorderRate: 0.10,
	})
	t.Cleanup(netSim.Close)

	nodes := make(map[string]*simChaosNode, len(ids))
	for i, id := range ids {
		nodes[id] = startSimChaosNode(t, id, dirs[id], peers, netSim, seed+int64(i+1))
	}
	t.Cleanup(func() {
		for _, id := range ids {
			if nodes[id] != nil {
				stopSimChaosNode(t, nodes[id])
				nodes[id] = nil
			}
		}
	})

	duration := 30 * time.Second
	if testing.Short() {
		duration = 3 * time.Second
	}

	acked := make(map[string]string)
	down := make(map[string]bool)
	seq := 0
	deadline := time.Now().Add(duration)

	for time.Now().Before(deadline) {
		switch rng.IntN(6) {
		case 0:
			// Crash at most 2 nodes so majority stays viable over time.
			if len(down) >= 2 {
				continue
			}
			victim := ids[rng.IntN(len(ids))]
			if down[victim] {
				continue
			}
			stopSimChaosNode(t, nodes[victim])
			nodes[victim] = nil
			down[victim] = true
		case 1:
			// Restart a crashed node from durable WAL/snapshots.
			for _, id := range ids {
				if down[id] {
					nodes[id] = startSimChaosNode(t, id, dirs[id], peers, netSim, seed+int64(rng.IntN(10000)))
					delete(down, id)
					break
				}
			}
		case 2:
			// Partition cluster (symmetric or asymmetric).
			if rng.IntN(2) == 0 {
				netSim.Isolate(ids[rng.IntN(len(ids))])
			} else {
				netSim.Partition(ids[:2], ids[2:])
			}
		case 3:
			netSim.Heal()
		case 4:
			// Periodic snapshot compaction + WAL segment pruning on a live node.
			target := ids[rng.IntN(len(ids))]
			if nodes[target] == nil {
				continue
			}
			st, stErr := nodes[target].node.Status(context.Background())
			if stErr == nil && st.CommitIndex > 0 {
				body, snapErr := nodes[target].store.Snapshot()
				if snapErr == nil {
					if err := nodes[target].node.Snapshot(context.Background(), st.CommitIndex, body); err != nil {
						continue
					}
				}
			}
		case 5:
			// Propose a KV mutation against whichever live node holds leadership.
			for _, id := range ids {
				if nodes[id] == nil {
					continue
				}
				st, stErr := nodes[id].node.Status(context.Background())
				if stErr != nil || st.Role != raft.RoleLeader {
					continue
				}
				seq++
				key := fmt.Sprintf("k-%d", seq%20)
				val := fmt.Sprintf("v-%d", seq)
				raw, encErr := kv.EncodeCommand(kv.Command{
					Type:  kv.CmdPut,
					Key:   key,
					Value: []byte(val),
				})
				if encErr != nil {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
				_, _, propErr := nodes[id].node.Propose(ctx, wal.EntryNormal, raw)
				cancel()
				if propErr == nil {
					acked[key] = val
				}
				break
			}
		}
		time.Sleep(60 * time.Millisecond)
	}

	// Bring everything up cleanly and heal all partitions.
	for _, id := range ids {
		if down[id] {
			nodes[id] = startSimChaosNode(t, id, dirs[id], peers, netSim, seed+int64(9000+len(id)))
			delete(down, id)
		}
	}
	netSim.Heal()

	// Wait for leader and commit a final barrier.
	var leaderID string
	require.Eventually(t, func() bool {
		for _, id := range ids {
			st, err := nodes[id].node.Status(context.Background())
			if err == nil && st.Role == raft.RoleLeader {
				leaderID = id
				return true
			}
		}
		return false
	}, 10*time.Second, 25*time.Millisecond)

	barrierCmd, err := kv.EncodeCommand(kv.Command{
		Type:  kv.CmdPut,
		Key:   "chaos-barrier",
		Value: []byte("done"),
	})
	require.NoError(t, err)
	barrierIdx, _, err := nodes[leaderID].node.Propose(context.Background(), wal.EntryNormal, barrierCmd)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		for _, id := range ids {
			st, stErr := nodes[id].node.Status(context.Background())
			if stErr != nil || st.LastApplied < barrierIdx {
				return false
			}
		}
		return true
	}, 10*time.Second, 25*time.Millisecond)

	// Allow local apply goroutines to process barrier.
	require.Eventually(t, func() bool {
		baseSnap, sErr := nodes[ids[0]].store.Snapshot()
		if sErr != nil {
			return false
		}
		for _, id := range ids[1:] {
			otherSnap, oErr := nodes[id].store.Snapshot()
			if oErr != nil || string(baseSnap) != string(otherSnap) {
				return false
			}
		}
		val, ok := nodes[ids[0]].store.Get("chaos-barrier")
		return ok && string(val) == "done"
	}, 5*time.Second, 25*time.Millisecond, "RAFTKV_SEED=%d", seed)
}

func freeChaosAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	return addr
}

func TestChaosRealClusterCrashAndSnapshot(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	raftAddrs := make(map[string]string, 3)
	clientAddrs := make(map[string]string, 3)
	adminAddrs := make(map[string]string, 3)
	peers := make([]string, 3)
	for i, id := range ids {
		raftAddrs[id] = freeChaosAddr(t)
		clientAddrs[id] = freeChaosAddr(t)
		adminAddrs[id] = freeChaosAddr(t)
		peers[i] = fmt.Sprintf("%s=%s", id, raftAddrs[id])
	}

	rootDir := t.TempDir()
	runtimes := make(map[string]*server.NodeRuntime, 3)
	startNode := func(id string) {
		cfg := config.Config{
			NodeID:                  id,
			RaftAddr:                raftAddrs[id],
			ClientAddr:              clientAddrs[id],
			AdminAddr:               adminAddrs[id],
			Peers:                   peers,
			DataDir:                 filepath.Join(rootDir, id),
			Bootstrap:               true,
			HeartbeatInterval:       35 * time.Millisecond,
			ElectionTimeoutMin:      200 * time.Millisecond,
			ElectionTimeoutMax:      400 * time.Millisecond,
			SnapshotThreshold:       20,
			SnapshotRetain:          2,
			WALSegmentSize:          512 * 1024,
			Fsync:                   "batch",
			MaxAppendEntries:        32,
			MaxAppendBytes:          config.DefaultMaxAppendBytes,
			MaxInflightAppends:      8,
			RaftRPCTimeout:          config.DefaultRaftRPCTimeout,
			RaftAppendTimeout:       config.DefaultRaftAppendTimeout,
			SnapshotProgressTimeout: config.DefaultSnapshotProgressTimeout,
			SnapshotInstallTimeout:  config.DefaultSnapshotInstallTimeout,
			RequestTimeout:          3 * time.Second,
			MaxKeyBytes:             1024,
			MaxValueBytes:           1024 * 1024,
			InsecureDev:             true,
			TLS:                     config.TLSConfig{Enabled: false},
			LogLevel:                "warn",
			LogFormat:               "json",
		}
		require.NoError(t, cfg.Validate())
		rt, err := server.NewNodeRuntime(server.RuntimeOptions{
			Config:      cfg,
			ClientAddrs: clientAddrs,
		})
		require.NoError(t, err)
		require.NoError(t, rt.Start())
		runtimes[id] = rt
	}
	stopNode := func(id string) {
		if runtimes[id] == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, runtimes[id].Stop(ctx))
		runtimes[id] = nil
	}

	for _, id := range ids {
		startNode(id)
	}
	t.Cleanup(func() {
		for _, id := range ids {
			if runtimes[id] != nil {
				stopNode(id)
			}
		}
	})

	seeds := []string{clientAddrs["n1"], clientAddrs["n2"], clientAddrs["n3"]}
	cl, err := client.New(client.Options{
		Addrs:       seeds,
		BaseBackoff: 25 * time.Millisecond,
		MaxBackoff:  250 * time.Millisecond,
		MaxAttempts: 12,
		RPCTimeout:  2 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })

	// Write enough keys to trigger snapshot compaction, crash leader twice, then read everything back.
	expected := make(map[string]string, 45)
	for i := range 45 {
		k := fmt.Sprintf("key-%02d", i)
		v := fmt.Sprintf("val-%02d", i)
		_, putErr := cl.Put(context.Background(), k, []byte(v))
		require.NoError(t, putErr, "RAFTKV_SEED=%d", seed)
		expected[k] = v

		if i == 15 || i == 30 {
			st, stErr := cl.Status(context.Background(), "")
			require.NoError(t, stErr)
			leader := st.GetLeaderId()
			require.NotEmpty(t, leader)
			stopNode(leader)
			time.Sleep(150 * time.Millisecond)
			startNode(leader)
		}
	}

	for k, v := range expected {
		got, found, getErr := cl.Get(context.Background(), k)
		require.NoError(t, getErr, "RAFTKV_SEED=%d", seed)
		require.True(t, found)
		require.Equal(t, v, string(got))
	}
}
