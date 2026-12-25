package raft

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/clock"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/transport"
	"github.com/roohi147/raftkv/internal/wal"
)

type diskNode struct {
	dir     string
	wal     *wal.WAL
	snaps   *snapshot.Store
	storage *WALStorage
	node    *Node
	applyCh chan ApplyMsg
	applied *appliedLog
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func openDiskNode(
	t *testing.T,
	dir string,
	id string,
	members []snapshot.Member,
	net *transport.SimNet,
	segSize int64,
	seed int64,
) *diskNode {
	t.Helper()

	w, rec, err := wal.Open(wal.Options{
		Dir:         filepath.Join(dir, "wal"),
		SegmentSize: segSize,
		SyncPolicy:  wal.SyncAlways,
	})
	require.NoError(t, err)

	snaps, err := snapshot.NewStore(filepath.Join(dir, "snap"), 2, nil)
	require.NoError(t, err)

	ws, err := NewWALStorage(w, rec, snaps)
	require.NoError(t, err)

	fwd := &lateHandler{}
	tr := net.Register(id, fwd)
	for _, m := range members {
		if m.ID != id {
			tr.AddPeer(m.ID, m.ID)
		}
	}

	applyCh := make(chan ApplyMsg, 256)
	n, err := NewNode(Config{
		ID:                 id,
		Peers:              members,
		HeartbeatInterval:  12 * time.Millisecond,
		ElectionTimeoutMin: 65 * time.Millisecond,
		ElectionTimeoutMax: 130 * time.Millisecond,
		RPCTimeout:         35 * time.Millisecond,
		Seed:               seed,
		Clock:              clock.NewReal(),
		Transport:          tr,
		Storage:            ws,
		ApplyCh:            applyCh,
	})
	require.NoError(t, err)
	fwd.set(n)

	dn := &diskNode{
		dir:     dir,
		wal:     w,
		snaps:   snaps,
		storage: ws,
		node:    n,
		applyCh: applyCh,
		applied: newAppliedLog(),
		stopCh:  make(chan struct{}),
	}
	dn.wg.Add(1)
	go func() {
		defer dn.wg.Done()
		for {
			select {
			case msg := <-applyCh:
				if msg.CommandValid {
					dn.applied.record(msg)
				}
			case <-dn.stopCh:
				return
			}
		}
	}()
	n.Start()
	return dn
}

func (d *diskNode) close(t *testing.T) {
	t.Helper()
	d.node.Stop()
	close(d.stopCh)
	d.wg.Wait()
	require.NoError(t, d.storage.Close())
}

func TestPersistenceAcrossRestarts(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", RaftAddr: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", RaftAddr: "n3", Role: snapshot.MemberVoter},
	}
	dirs := map[string]string{
		"n1": t.TempDir(),
		"n2": t.TempDir(),
		"n3": t.TempDir(),
	}

	net := transport.NewSimNet(seed, nil)
	defer net.Close()

	nodes := make(map[string]*diskNode, 3)
	for i, id := range ids {
		nodes[id] = openDiskNode(t, dirs[id], id, members, net, 4096, seed+int64(i+1)*19)
	}
	defer func() {
		for _, dn := range nodes {
			if dn != nil {
				dn.close(t)
			}
		}
	}()

	waitDiskLeader := func() string {
		var lid string
		require.Eventually(t, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			count := 0
			for _, id := range ids {
				st, err := nodes[id].node.Status(ctx)
				if err == nil && st.Role == RoleLeader {
					count++
					lid = id
				}
			}
			return count == 1
		}, 4*time.Second, 10*time.Millisecond)
		return lid
	}

	leader := waitDiskLeader()
	var committedIdx uint64
	for i := range 6 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		idx, _, err := nodes[leader].node.Propose(ctx, wal.EntryNormal, []byte(fmt.Sprintf("persist-%d", i)))
		cancel()
		require.NoError(t, err)
		committedIdx = idx
	}

	require.Eventually(t, func() bool {
		for _, id := range ids {
			if _, ok := nodes[id].applied.get(committedIdx); !ok {
				return false
			}
		}
		return true
	}, 3*time.Second, 10*time.Millisecond)

	// Record each node's term and close all nodes to simulate full cluster restart.
	prevTerms := make(map[string]uint64, 3)
	for _, id := range ids {
		st, err := nodes[id].node.Status(context.Background())
		require.NoError(t, err)
		prevTerms[id] = st.Term
		nodes[id].close(t)
		nodes[id] = nil
	}

	// Reopen all nodes from their WAL directories.
	for i, id := range ids {
		nodes[id] = openDiskNode(t, dirs[id], id, members, net, 4096, seed+int64(i+1)*29)
		st, err := nodes[id].node.Status(context.Background())
		require.NoError(t, err)
		require.GreaterOrEqual(t, st.Term, prevTerms[id])
		require.GreaterOrEqual(t, st.LastLogIndex, committedIdx)
	}

	// Verify restarted nodes re-applied persisted committed entries up to committedIdx.
	require.Eventually(t, func() bool {
		for _, id := range ids {
			if _, ok := nodes[id].applied.get(committedIdx); !ok {
				return false
			}
		}
		return true
	}, 3*time.Second, 10*time.Millisecond)

	// Propose a new command after restart.
	leader2 := waitDiskLeader()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	idx2, _, err := nodes[leader2].node.Propose(ctx, wal.EntryNormal, []byte("after-restart"))
	cancel()
	require.NoError(t, err)
	require.Greater(t, idx2, committedIdx)
}

func TestSnapshotCompactionAndWALSegmentDeletion(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	dir := t.TempDir()
	members := []snapshot.Member{{ID: "n1", RaftAddr: "n1", Role: snapshot.MemberVoter}}
	net := transport.NewSimNet(seed, nil)
	defer net.Close()

	// Single-node disk cluster with small WAL segment size (220 bytes) to force rotation.
	dn := openDiskNode(t, dir, "n1", members, net, 220, seed)
	closedEarly := false
	defer func() {
		if !closedEarly {
			dn.close(t)
		}
	}()

	require.Eventually(t, func() bool {
		st, err := dn.node.Status(context.Background())
		return err == nil && st.Role == RoleLeader
	}, 2*time.Second, 10*time.Millisecond)

	var lastIdx uint64
	for i := range 24 {
		idx, _, err := dn.node.Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("val-%02d-padding-bytes", i)))
		require.NoError(t, err)
		lastIdx = idx
	}
	require.Eventually(t, func() bool {
		_, ok := dn.applied.get(lastIdx)
		return ok
	}, 2*time.Second, 10*time.Millisecond)

	segsBefore := dn.wal.SegmentFiles()
	require.Greater(t, len(segsBefore), 3)

	// Compact up to lastIdx - 3 so multiple closed segments are deleted while tail remains.
	snapIdx := lastIdx - 3
	snapBody := []byte("kv-snapshot-at-compaction")
	require.NoError(t, dn.node.Snapshot(context.Background(), snapIdx, snapBody))

	segsAfter := dn.wal.SegmentFiles()
	require.Less(t, len(segsAfter), len(segsBefore))

	// Restart node from disk and verify snapshot + tail WAL entries recover cleanly.
	dn.close(t)
	closedEarly = true

	dn2 := openDiskNode(t, dir, "n1", members, net, 220, seed+1)
	defer dn2.close(t)

	st, err := dn2.node.Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, lastIdx, st.LastLogIndex)
	require.GreaterOrEqual(t, st.CommitIndex, lastIdx)

	// Tail entries after snapIdx should be replayed into ApplyCh.
	require.Eventually(t, func() bool {
		_, ok := dn2.applied.get(lastIdx)
		return ok
	}, 2*time.Second, 10*time.Millisecond)

	loadedSnap, err := dn2.snaps.LoadLatest()
	require.NoError(t, err)
	require.Equal(t, snapIdx, loadedSnap.Header.Index)
	require.Equal(t, snapBody, loadedSnap.Body)
}

func TestInstallSnapshotToLaggingFollower(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 8, 8)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)

	// Pick a follower and isolate it completely.
	var lagging string
	for _, id := range ids {
		if id != leader {
			lagging = id
			break
		}
	}
	c.net.Isolate(lagging)

	// Commit 25 entries on the remaining 2 nodes.
	var snapTargetIdx uint64
	for i := range 25 {
		idx, _ := c.proposeUntilSuccess(t, []byte(fmt.Sprintf("snap-entry-%02d", i)))
		if i == 19 {
			snapTargetIdx = idx
		}
	}

	var active []string
	for _, id := range ids {
		if id != lagging {
			active = append(active, id)
		}
	}
	c.waitAppliedOnAll(t, active, snapTargetIdx)

	// Trigger snapshot compaction on leader (discards entries <= snapTargetIdx).
	leaderNow, _ := c.waitLeader(t, active)
	snapPayload := []byte("full-state-at-snapTargetIdx")
	require.NoError(t, c.nodes[leaderNow].Snapshot(context.Background(), snapTargetIdx, snapPayload))

	// Watch lagging node's applyCh for SnapshotValid message after healing.
	// Note: buildRepCluster's collector drains applyCh; wrap/replace or verify via Store!
	c.net.Heal()

	// Propose a couple more entries after healing and verify lagging catches up cleanly.
	finalIdx, _ := c.proposeUntilSuccess(t, []byte("post-snapshot-entry"))
	c.waitAppliedOnAll(t, ids, finalIdx)

	// Verify lagging node's Storage received the snapshot and its status matches.
	_, snapGot, hasSnap, err := c.stores[lagging].Load()
	require.NoError(t, err)
	require.True(t, hasSnap)
	require.GreaterOrEqual(t, snapGot.Header.Index, snapTargetIdx)
	require.Equal(t, snapPayload, snapGot.Body)

	stLag, err := c.nodes[lagging].Status(context.Background())
	require.NoError(t, err)
	require.GreaterOrEqual(t, stLag.LastApplied, finalIdx)
}

func TestInstallSnapshotChunkedOverGRPC(t *testing.T) {
	t.Parallel()

	ids := []string{"n1", "n2", "n3"}
	members := []snapshot.Member{
		{ID: "n1", Role: snapshot.MemberVoter},
		{ID: "n2", Role: snapshot.MemberVoter},
		{ID: "n3", Role: snapshot.MemberVoter},
	}

	stores := make(map[string]*MemStorage, 3)
	fwds := make(map[string]*lateHandler, 3)
	trans := make(map[string]*transport.GRPCTransport, 3)

	for _, id := range ids {
		stores[id] = NewMemStorage()
		fwds[id] = &lateHandler{}
		g, err := transport.NewGRPC(transport.GRPCOptions{ListenAddr: "127.0.0.1:0", Handler: fwds[id]})
		require.NoError(t, err)
		require.NoError(t, g.Start())
		t.Cleanup(func() { require.NoError(t, g.Stop()) })
		trans[id] = g
	}
	for _, id := range ids {
		for _, peer := range ids {
			if peer != id {
				trans[id].AddPeer(peer, trans[peer].Addr())
			}
		}
	}

	// Start only n1 and n2 first so n3 lags completely behind compaction.
	nodes := make(map[string]*Node, 3)
	for _, id := range ids {
		n, err := NewNode(Config{
			ID:                 id,
			Peers:              members,
			HeartbeatInterval:  30 * time.Millisecond,
			ElectionTimeoutMin: 200 * time.Millisecond,
			ElectionTimeoutMax: 400 * time.Millisecond,
			RPCTimeout:         100 * time.Millisecond,
			Clock:              clock.NewReal(),
			Transport:          trans[id],
			Storage:            stores[id],
		})
		require.NoError(t, err)
		if id != "n3" {
			fwds[id].set(n)
		}
		nodes[id] = n
	}

	nodes["n1"].Start()
	defer nodes["n1"].Stop()
	nodes["n2"].Start()
	defer nodes["n2"].Stop()

	var leaderNode *Node
	require.Eventually(t, func() bool {
		for _, id := range []string{"n1", "n2"} {
			st, err := nodes[id].Status(context.Background())
			if err == nil && st.Role == RoleLeader {
				leaderNode = nodes[id]
				return true
			}
		}
		return false
	}, 4*time.Second, 20*time.Millisecond)

	var snapIdx uint64
	for i := range 5 {
		idx, _, err := leaderNode.Propose(context.Background(), wal.EntryNormal, []byte(fmt.Sprintf("grpc-%d", i)))
		require.NoError(t, err)
		snapIdx = idx
	}

	bigBody := make([]byte, transport.InstallSnapshotChunkSize+4096)
	for i := range bigBody {
		bigBody[i] = byte(i % 253)
	}
	require.NoError(t, leaderNode.Snapshot(context.Background(), snapIdx, bigBody))

	// Now bring n3 online; leader must automatically replicate the >1 MiB snapshot via chunked gRPC.
	fwds["n3"].set(nodes["n3"])
	nodes["n3"].Start()
	defer nodes["n3"].Stop()

	require.Eventually(t, func() bool {
		st3, err := nodes["n3"].Status(context.Background())
		return err == nil && st3.SnapshotIndex >= snapIdx
	}, 5*time.Second, 20*time.Millisecond)

	_, snapGot, hasSnap, err := stores["n3"].Load()
	require.NoError(t, err)
	require.True(t, hasSnap)
	require.Equal(t, bigBody, snapGot.Body)
}

func TestInstallSnapshotIgnoresStaleBelowCommitIndex(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 8, 8)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)
	var follower string
	for _, id := range ids {
		if id != leader {
			follower = id
			break
		}
	}

	var idx uint64
	for i := range 5 {
		proposed, _ := c.proposeUntilSuccess(t, []byte(fmt.Sprintf("keep-%d", i)))
		idx = proposed
	}
	c.waitAppliedOnAll(t, ids, idx)

	stBefore, err := c.nodes[follower].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(0), stBefore.SnapshotIndex)
	require.GreaterOrEqual(t, stBefore.CommitIndex, uint64(5))

	// Inject a stale snapshot whose LastIncludedIndex <= follower's commitIndex.
	resp, err := c.nodes[follower].HandleInstallSnapshot(context.Background(), &raftkvv1.InstallSnapshotRequest{
		Term:              stBefore.Term,
		LeaderId:          stBefore.LeaderID,
		LastIncludedIndex: 3,
		LastIncludedTerm:  1,
		Data:              []byte("stale-snapshot-body"),
		Done:              true,
	})
	require.NoError(t, err)
	require.Equal(t, stBefore.Term, resp.GetTerm())

	stAfter, err := c.nodes[follower].Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(0), stAfter.SnapshotIndex)
	require.GreaterOrEqual(t, stAfter.CommitIndex, stBefore.CommitIndex)

	_, _, hasSnap, err := c.stores[follower].Load()
	require.NoError(t, err)
	require.False(t, hasSnap)
}
