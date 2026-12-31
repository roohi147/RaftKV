package integration_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/raft"
	"github.com/roohi147/raftkv/internal/server"
	"github.com/roohi147/raftkv/internal/testutil"
	"github.com/roohi147/raftkv/pkg/client"
)

func TestScanAndPrefixMultiNodeBothEngines(t *testing.T) {
	for _, engine := range []string{"memory", "lsm"} {
		t.Run(engine, func(t *testing.T) {
			const n = 3
			ids := []string{"n1", "n2", "n3"}
			raftAddrs := make(map[string]string, n)
			clientAddrs := make(map[string]string, n)
			adminAddrs := make(map[string]string, n)
			peers := make([]string, n)
			for i, id := range ids {
				raftAddrs[id] = testutil.FreeAddr(t)
				clientAddrs[id] = testutil.FreeAddr(t)
				adminAddrs[id] = testutil.FreeAddr(t)
				peers[i] = fmt.Sprintf("%s=%s", id, raftAddrs[id])
			}

			rootDir := t.TempDir()
			nodes := make(map[string]*server.NodeRuntime, n)
			for _, id := range ids {
				cfg := config.Default()
				cfg.NodeID = id
				cfg.RaftAddr = raftAddrs[id]
				cfg.ClientAddr = clientAddrs[id]
				cfg.AdminAddr = adminAddrs[id]
				cfg.Peers = peers
				cfg.DataDir = filepath.Join(rootDir, id)
				cfg.Bootstrap = true
				cfg.HeartbeatInterval = 40 * time.Millisecond
				cfg.ElectionTimeoutMin = 220 * time.Millisecond
				cfg.ElectionTimeoutMax = 440 * time.Millisecond
				cfg.Fsync = "batch"
				cfg.InsecureDev = true
				cfg.TLS.Enabled = false
				cfg.LogLevel = "warn"
				cfg.StorageEngine = engine
				cfg.LSMMemtableBytes = 1024
				cfg.LSMCompactionTrigger = 2
				require.NoError(t, cfg.Validate())

				rt, err := server.NewNodeRuntime(server.RuntimeOptions{
					Config:      cfg,
					ClientAddrs: clientAddrs,
				})
				require.NoError(t, err)
				require.NoError(t, rt.Start())
				nodes[id] = rt
			}
			t.Cleanup(func() {
				for _, id := range ids {
					if nodes[id] != nil {
						ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
						require.NoError(t, nodes[id].Stop(ctx))
						cancel()
					}
				}
			})

			var leaderID, followerID string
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
			for _, id := range ids {
				if id != leaderID {
					followerID = id
					break
				}
			}

			// Start targeting a follower so LeaderHint redirect is exercised for Scan too.
			cl, err := client.New(client.Options{
				Addrs:       []string{clientAddrs[followerID], clientAddrs[leaderID]},
				BaseBackoff: 20 * time.Millisecond,
				MaxBackoff:  200 * time.Millisecond,
				MaxAttempts: 10,
				RPCTimeout:  5 * time.Second,
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, cl.Close()) })

			for i := range 15 {
				_, perr := cl.Put(context.Background(), fmt.Sprintf("p/%02d", i), []byte(fmt.Sprintf("v%02d", i)))
				require.NoError(t, perr)
			}
			_, err = cl.Put(context.Background(), "q/01", []byte("other"))
			require.NoError(t, err)

			var scanned []string
			err = cl.ScanAll(context.Background(), client.ScanOptions{
				StartKey: "p/02",
				EndKey:   "p/12",
				Limit:    3,
			}, func(kv client.KVPair) error {
				scanned = append(scanned, kv.Key)
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, []string{
				"p/02", "p/03", "p/04", "p/05", "p/06", "p/07", "p/08", "p/09", "p/10", "p/11",
			}, scanned)

			prefRes, err := cl.ScanPrefix(context.Background(), "p/1", client.ScanOptions{Reverse: true})
			require.NoError(t, err)
			require.False(t, prefRes.HasMore)
			require.Len(t, prefRes.Items, 5)
			require.Equal(t, "p/14", prefRes.Items[0].Key)
			require.Equal(t, "p/10", prefRes.Items[4].Key)
		})
	}
}
