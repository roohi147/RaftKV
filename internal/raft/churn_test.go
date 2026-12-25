package raft

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/transport"
	"github.com/roohi147/raftkv/internal/wal"
)

func TestChurnCrashRestartPartition(t *testing.T) {
	t.Parallel()
	seed := testSeed(t)
	rng := rand.New(rand.NewPCG(uint64(seed), uint64(seed)^0xa5a5a5a55a5a5a5a)) //nolint:gosec // deterministic seeded test PRNG

	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	idxOf := make(map[string]int, len(ids))
	for i, id := range ids {
		idxOf[id] = i
	}

	c := buildRepCluster(t, ids, seed, nil, 16, 8)
	c.net.SetDefaultRule(transport.LinkRule{
		DropRate:    0.04,
		MinDelay:    1 * time.Millisecond,
		MaxDelay:    10 * time.Millisecond,
		ReorderRate: 0.08,
	})
	c.startAll()

	c.waitLeader(t, ids)

	down := make(map[string]bool, len(ids))
	acked := make([]string, 0, 32)
	seq := 0

	deadline := time.Now().Add(1200 * time.Millisecond)
	for time.Now().Before(deadline) {
		switch rng.IntN(5) {
		case 0:
			if len(down) >= 2 {
				continue
			}
			victim := ids[rng.IntN(len(ids))]
			if down[victim] {
				continue
			}
			c.nodes[victim].Stop()
			down[victim] = true
		case 1:
			for _, id := range ids {
				if down[id] {
					c.createNode(t, idxOf[id]+rng.IntN(100), id, c.stores[id], c.applyCh[id], 16, 8)
					c.nodes[id].Start()
					delete(down, id)
					break
				}
			}
		case 2:
			g1 := []string{ids[0], ids[1]}
			g2 := []string{ids[2], ids[3], ids[4]}
			if rng.IntN(2) == 0 {
				v := ids[rng.IntN(len(ids))]
				g1 = []string{v}
				g2 = nil
				for _, id := range ids {
					if id != v {
						g2 = append(g2, id)
					}
				}
			}
			c.net.Partition(g1, g2)
		case 3:
			c.net.Heal()
		case 4:
			seq++
			payload := fmt.Sprintf("churn-%d", seq)
			for _, id := range ids {
				if down[id] {
					continue
				}
				st, err := c.nodes[id].Status(context.Background())
				if err != nil || st.Role != RoleLeader {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				_, _, propErr := c.nodes[id].Propose(ctx, wal.EntryNormal, []byte(payload))
				cancel()
				if propErr == nil {
					acked = append(acked, payload)
				}
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
	}

	for id := range down {
		c.createNode(t, idxOf[id]+100, id, c.stores[id], c.applyCh[id], 16, 8)
		c.nodes[id].Start()
		delete(down, id)
	}
	c.net.Heal()

	c.waitLeader(t, ids)
	finalIdx, _ := c.proposeUntilSuccess(t, []byte("churn-final-barrier"))
	c.waitAppliedOnAll(t, ids, finalIdx)

	// Verify every node applied identical entries across 1..finalIdx and preserved all acked writes.
	present := make(map[string]bool, finalIdx)
	for idx := uint64(1); idx <= finalIdx; idx++ {
		m0, ok0 := c.applied[ids[0]].get(idx)
		require.True(t, ok0, "missing index %d on %s", idx, ids[0])
		for _, id := range ids[1:] {
			mi, oki := c.applied[id].get(idx)
			require.True(t, oki, "missing index %d on %s", idx, id)
			require.Equal(t, m0.CommandKind, mi.CommandKind, "kind mismatch at index %d on %s", idx, id)
			require.Equal(t, m0.Command, mi.Command, "command mismatch at index %d on %s", idx, id)
		}
		if m0.CommandKind == wal.EntryNormal {
			present[string(m0.Command)] = true
		}
	}
	for _, p := range acked {
		require.True(t, present[p], "acknowledged entry %q missing after churn", p)
	}
}
