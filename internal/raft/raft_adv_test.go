package raft

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/transport"
	"github.com/roohi147/raftkv/internal/wal"
)

func TestMinorityPartitionStaysLeaderlessThenHeals(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	c := buildRepCluster(t, ids, seed, nil, 64, 16)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)
	c.proposeUntilSuccess(t, []byte("before-split"))

	// Partition cluster into a 2-node minority vs 3-node majority (or isolate leader in minority).
	minority := []string{leader}
	var majority []string
	for _, id := range ids {
		if id != leader {
			if len(minority) < 2 {
				minority = append(minority, id)
			} else {
				majority = append(majority, id)
			}
		}
	}
	c.net.Partition(minority, majority)

	// Majority elects a new leader and commits entries while minority cannot elect or commit.
	majLeader, _ := c.waitLeader(t, majority)
	require.NotEqual(t, leader, majLeader)
	majIdx, _ := c.proposeUntilSuccess(t, []byte("majority-write"))
	c.waitAppliedOnAll(t, majority, majIdx)

	// Old leader on minority side must step down (CheckQuorum) and reject proposals/reads.
	require.Eventually(t, func() bool {
		st, err := c.nodes[leader].Status(context.Background())
		return err == nil && st.Role != RoleLeader
	}, 2*time.Second, 15*time.Millisecond)

	// Minority side cannot elect a leader on its own.
	time.Sleep(350 * time.Millisecond)
	for _, id := range minority {
		st, err := c.nodes[id].Status(context.Background())
		require.NoError(t, err)
		require.NotEqual(t, RoleLeader, st.Role)
	}

	c.net.Heal()
	barrierIdx, _ := c.proposeUntilSuccess(t, []byte("healed-barrier"))
	c.waitAppliedOnAll(t, ids, barrierIdx)
}

func TestSimultaneousMajorityRestartPreservesCommittedEntries(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)
	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 64, 16)
	c.startAll()

	c.waitLeader(t, ids)
	var lastIdx uint64
	for i := range 10 {
		lastIdx, _ = c.proposeUntilSuccess(t, []byte(fmt.Sprintf("pre-restart-%d", i)))
	}
	c.waitAppliedOnAll(t, ids, lastIdx)

	// Stop all nodes simultaneously and restart them from persisted WAL + HardState.
	for _, id := range ids {
		c.nodes[id].Stop()
	}
	for i, id := range ids {
		c.createNode(t, i+20, id, c.stores[id], c.applyCh[id], 64, 16)
		c.nodes[id].Start()
	}

	c.waitLeader(t, ids)
	finalIdx, _ := c.proposeUntilSuccess(t, []byte("post-simultaneous-restart"))
	c.waitAppliedOnAll(t, ids, finalIdx)

	for idx := uint64(1); idx <= finalIdx; idx++ {
		m0, ok0 := c.applied[ids[0]].get(idx)
		require.True(t, ok0, "missing index %d on %s", idx, ids[0])
		for _, id := range ids[1:] {
			mi, oki := c.applied[id].get(idx)
			require.True(t, oki, "missing index %d on %s", idx, id)
			require.Equal(t, m0.Command, mi.Command)
		}
	}
}

func TestRapidLeadershipTransitionsAndDuplicateDelayedRPCs(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	c := buildRepCluster(t, ids, seed, nil, 32, 8)
	c.net.SetDefaultRule(transport.LinkRule{
		DropRate:      0.05,
		DuplicateRate: 0.15,
		ReorderRate:   0.20,
		MinDelay:      2 * time.Millisecond,
		MaxDelay:      18 * time.Millisecond,
	})
	c.startAll()

	for round := range 4 {
		leader, _ := c.waitLeader(t, ids)
		idx, _ := c.proposeUntilSuccess(t, []byte(fmt.Sprintf("xfer-round-%d", round)))
		c.waitAppliedOnAll(t, ids, idx)

		var target string
		for _, id := range ids {
			if id != leader {
				target = id
				break
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if _, xerr := c.nodes[leader].TransferLeadership(ctx, target); xerr != nil {
			t.Logf("transfer leadership round %d: %v", round, xerr)
		}
		cancel()

		ctxP, cancelP := context.WithTimeout(context.Background(), 300*time.Millisecond)
		if _, _, perr := c.nodes[leader].Propose(ctxP, wal.EntryNormal, []byte(fmt.Sprintf("stale-%d", round))); perr != nil {
			// Best-effort stale-leader proposal during leadership handoff.
			_ = perr
		}
		cancelP()
	}

	c.net.SetDefaultRule(transport.LinkRule{})
	c.waitLeader(t, ids)
	finalIdx, _ := c.proposeUntilSuccess(t, []byte("final-after-rpc-chaos"))
	c.waitAppliedOnAll(t, ids, finalIdx)

	for idx := uint64(1); idx <= finalIdx; idx++ {
		m0, ok0 := c.applied[ids[0]].get(idx)
		require.True(t, ok0)
		for _, id := range ids[1:] {
			mi, oki := c.applied[id].get(idx)
			require.True(t, oki)
			require.Equal(t, m0.Command, mi.Command)
		}
	}
}
