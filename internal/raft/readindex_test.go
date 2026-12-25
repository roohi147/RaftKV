package raft

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/wal"
)

func TestReadIndexQuorumAndApplyBarrier(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 8, 8)
	c.startAll()

	leader, _ := c.waitLeader(t, ids)
	follower := "n1"
	if leader == "n1" {
		follower = "n2"
	}

	// Follower must reject ReadIndex (no stale reads).
	_, err := c.nodes[follower].ReadIndex(context.Background())
	require.ErrorIs(t, err, ErrNotLeader)

	idx, _ := c.proposeUntilSuccess(t, []byte("read-fence"))
	c.waitAppliedOnAll(t, ids, idx)

	leaderNow, _ := c.waitLeader(t, ids)
	readIdx, err := c.nodes[leaderNow].ReadIndex(context.Background())
	require.NoError(t, err)
	require.GreaterOrEqual(t, readIdx, idx)

	// Drain applied messages through readIdx must already be present.
	st, err := c.nodes[leaderNow].Status(context.Background())
	require.NoError(t, err)
	require.GreaterOrEqual(t, st.LastApplied, readIdx)
}

func TestReadIndexBlockedOnPartitionedStaleLeader(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)

	ids := []string{"n1", "n2", "n3"}
	c := buildRepCluster(t, ids, seed, nil, 8, 8)
	c.startAll()

	oldLeader, _ := c.waitLeader(t, ids)
	idx, _ := c.proposeUntilSuccess(t, []byte("before-split"))
	c.waitAppliedOnAll(t, ids, idx)

	// Isolate oldLeader so it cannot reach a majority anymore.
	c.net.Isolate(oldLeader)

	// ReadIndex on isolated oldLeader must NOT succeed (either times out or fails with ErrLeadershipLost/ErrNotLeader).
	ctx, cancel := context.WithTimeout(context.Background(), 220*time.Millisecond)
	defer cancel()
	_, err := c.nodes[oldLeader].ReadIndex(ctx)
	require.Error(t, err)

	// Majority side elects a new leader and serves ReadIndex cleanly.
	var majority []string
	for _, id := range ids {
		if id != oldLeader {
			majority = append(majority, id)
		}
	}
	newLeader, _ := c.waitLeader(t, majority)
	newIdx, _, err := c.nodes[newLeader].Propose(context.Background(), wal.EntryNormal, []byte("after-split"))
	require.NoError(t, err)
	c.waitAppliedOnAll(t, majority, newIdx)

	readIdx, err := c.nodes[newLeader].ReadIndex(context.Background())
	require.NoError(t, err)
	require.GreaterOrEqual(t, readIdx, newIdx)
}
