package raft

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/clock"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/wal"
)

func TestMembershipAddAndRemoveUnderLoad(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 16, 8)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)

	// Start n4 configured as non-voting learner so it never starts spurious elections before joining.
	st4 := NewMemStorage()
	applyCh4 := make(chan ApplyMsg, 512)
	log4 := newAppliedLog()
	c.doneWg.Add(1)
	go func() {
		defer c.doneWg.Done()
		for {
			select {
			case msg := <-applyCh4:
				log4.record(msg)
			case <-c.stopCh:
				return
			}
		}
	}()

	fwd4 := &lateHandler{}
	tr4 := c.net.Register("n4", fwd4)
	for _, id := range ids {
		tr4.AddPeer(id, id)
	}
	peers4 := append(cloneMembers(c.members), snapshot.Member{ID: "n4", RaftAddr: "n4", Role: snapshot.MemberLearner})
	n4, err := NewNode(Config{
		ID:                 "n4",
		Peers:              peers4,
		HeartbeatInterval:  12 * time.Millisecond,
		ElectionTimeoutMin: 65 * time.Millisecond,
		ElectionTimeoutMax: 130 * time.Millisecond,
		RPCTimeout:         35 * time.Millisecond,
		MaxAppendEntries:   16,
		MaxInflightAppends: 8,
		Seed:               seed + 777,
		Clock:              clock.NewReal(),
		Transport:          tr4,
		Storage:            st4,
		ApplyCh:            applyCh4,
	})
	require.NoError(t, err)
	fwd4.set(n4)
	c.nodes["n4"] = n4
	n4.Start()
	defer n4.Stop()

	// Continuously submit writes while changing cluster membership.
	var stopLoad atomic.Bool
	var ackedMu sync.Mutex
	var acked []string
	var loadWg sync.WaitGroup
	loadWg.Add(1)
	go func() {
		defer loadWg.Done()
		seq := 0
		for !stopLoad.Load() {
			seq++
			payload := fmt.Sprintf("load-%04d", seq)
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			curLeader, _ := c.findCurrentLeader([]string{"n1", "n2", "n3", "n4"})
			if curLeader != "" {
				_, _, propErr := c.nodes[curLeader].Propose(ctx, wal.EntryNormal, []byte(payload))
				if propErr == nil {
					ackedMu.Lock()
					acked = append(acked, payload)
					ackedMu.Unlock()
				}
			}
			cancel()
			time.Sleep(10 * time.Millisecond)
		}
	}()

	// Add n4 (learner -> catch up -> promoted voter) while traffic flows.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	members, err := c.nodes[leader].AddNode(ctx, "n4", "n4", false)
	require.NoError(t, err)

	var n4Role snapshot.MemberRole
	for _, m := range members {
		if m.ID == "n4" {
			n4Role = m.Role
		}
	}
	require.Equal(t, snapshot.MemberVoter, n4Role)

	// Pick a non-leader voter to remove while load continues.
	curLeader, _ := c.waitLeader(t, []string{"n1", "n2", "n3", "n4"})
	var victim string
	for _, id := range []string{"n1", "n2", "n3"} {
		if id != curLeader {
			victim = id
			break
		}
	}
	membersAfterRem, err := c.nodes[curLeader].RemoveNode(ctx, victim)
	require.NoError(t, err)
	for _, m := range membersAfterRem {
		require.NotEqual(t, victim, m.ID)
	}

	stopLoad.Store(true)
	loadWg.Wait()

	// Final barrier across the active 3 voters [ids \ {victim}] + n4.
	var remaining []string
	for _, id := range []string{"n1", "n2", "n3"} {
		if id != victim {
			remaining = append(remaining, id)
		}
	}
	finalLeader, _ := c.waitLeader(t, append(append([]string(nil), remaining...), "n4"))
	finalIdx, _, err := c.nodes[finalLeader].Propose(ctx, wal.EntryNormal, []byte("final-membership-barrier"))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		if _, ok := log4.get(finalIdx); !ok {
			return false
		}
		for _, id := range remaining {
			if _, ok := c.applied[id].get(finalIdx); !ok {
				return false
			}
		}
		return true
	}, 4*time.Second, 15*time.Millisecond)

	// Every remaining member (including newly promoted n4) applied identical data.
	ackedMu.Lock()
	ackedCopy := append([]string(nil), acked...)
	ackedMu.Unlock()
	present := make(map[string]bool, finalIdx)
	for idx := uint64(1); idx <= finalIdx; idx++ {
		m4, ok := log4.get(idx)
		require.True(t, ok, "n4 missing idx %d", idx)
		for _, id := range remaining {
			mi, okR := c.applied[id].get(idx)
			require.True(t, okR, "%s missing idx %d", id, idx)
			require.Equal(t, m4.Command, mi.Command)
		}
		if m4.CommandKind == wal.EntryNormal {
			present[string(m4.Command)] = true
		}
	}
	for _, payload := range ackedCopy {
		require.True(t, present[payload], "missing acknowledged payload %s", payload)
	}
}

func (c *repCluster) findCurrentLeader(ids []string) (string, uint64) {
	for _, id := range ids {
		st, err := c.nodes[id].Status(context.Background())
		if err == nil && st.Role == RoleLeader {
			return id, st.Term
		}
	}
	return "", 0
}

func TestLeadershipTransferTimeoutNow(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 16, 8)
	c.startAll()

	oldLeader, _ := c.waitLeader(t, ids)
	idx, _ := c.proposeUntilSuccess(t, []byte("pre-transfer"))
	c.waitAppliedOnAll(t, ids, idx)

	var target string
	for _, id := range ids {
		if id != oldLeader {
			target = id
			break
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	newLeader, err := c.nodes[oldLeader].TransferLeadership(ctx, target)
	require.NoError(t, err)
	require.Equal(t, target, newLeader)

	stOld, err := c.nodes[oldLeader].Status(ctx)
	require.NoError(t, err)
	require.Equal(t, RoleFollower, stOld.Role)

	stNew, err := c.nodes[target].Status(ctx)
	require.NoError(t, err)
	require.Equal(t, RoleLeader, stNew.Role)

	postIdx, _, err := c.nodes[target].Propose(ctx, wal.EntryNormal, []byte("post-transfer"))
	require.NoError(t, err)
	c.waitAppliedOnAll(t, ids, postIdx)
}

func TestConfigChangeRulesAndEffectOnAppend(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 8, 8)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)
	// Ensure no-op has committed in current term.
	idx, _ := c.proposeUntilSuccess(t, []byte("barrier"))
	c.waitAppliedOnAll(t, ids, idx)

	// Cannot remove non-existent node or promote voter.
	err := c.nodes[leader].ProposeConfigChange(context.Background(), ConfigChange{Op: ConfigRemoveNode, NodeID: "nope"})
	require.ErrorIs(t, err, ErrMemberNotFound)
	err = c.nodes[leader].ProposeConfigChange(context.Background(), ConfigChange{Op: ConfigPromoteLearner, NodeID: "n1"})
	require.ErrorIs(t, err, ErrMemberExists)

	// Partition leader alone briefly to test immediate effect-on-append and single uncommitted limit.
	var others []string
	for _, id := range ids {
		if id != leader {
			others = append(others, id)
		}
	}
	c.net.Partition([]string{leader}, others)

	// Fire a config change that cannot commit yet while isolated.
	errCh := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		errCh <- c.nodes[leader].ProposeConfigChange(ctx, ConfigChange{
			Op:       ConfigAddLearner,
			NodeID:   "n4",
			RaftAddr: "n4",
		})
	}()

	// Before commit, leader's membership immediately contains n4 (Dissertation §4.1).
	require.Eventually(t, func() bool {
		st, stErr := c.nodes[leader].Status(context.Background())
		if stErr != nil || st.Role != RoleLeader {
			return false
		}
		for _, m := range st.Members {
			if m.ID == "n4" && m.Role == snapshot.MemberLearner {
				return true
			}
		}
		return false
	}, time.Second, 5*time.Millisecond)

	// A concurrent second config change while first is still uncommitted must fail with ErrConfigChangePending.
	stNow, stErr := c.nodes[leader].Status(context.Background())
	if stErr == nil && stNow.Role == RoleLeader {
		err2 := c.nodes[leader].ProposeConfigChange(context.Background(), ConfigChange{
			Op:       ConfigAddLearner,
			NodeID:   "n5",
			RaftAddr: "n5",
		})
		require.ErrorIs(t, err2, ErrConfigChangePending)
	}
	propErr := <-errCh
	require.Error(t, propErr)
}
