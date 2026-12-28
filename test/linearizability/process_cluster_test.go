package linearizability

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
)

var (
	serverBinOnce sync.Once
	serverBinDir  string
	serverBinPath string
	serverBinErr  error
)

func buildServerBinary(t *testing.T) string {
	t.Helper()
	serverBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "raftkv-lin-bin-")
		if err != nil {
			serverBinErr = err
			return
		}
		serverBinDir = dir
		binPath := filepath.Join(dir, "raftkv-server")
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		// Build the current cmd/raftkv-server source once for all subprocess chaos tests.
		cmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, "../../cmd/raftkv-server") //nolint:gosec // static package path
		out, err := cmd.CombinedOutput()
		if err != nil {
			serverBinErr = fmt.Errorf("build raftkv-server: %w\n%s", err, string(out))
			return
		}
		serverBinPath = binPath
	})
	require.NoError(t, serverBinErr)
	return serverBinPath
}

func cleanupServerBinary() {
	if serverBinDir != "" {
		if err := os.RemoveAll(serverBinDir); err != nil {
			fmt.Fprintf(os.Stderr, "cleanup server binary dir %s: %v\n", serverBinDir, err)
		}
	}
}

type serverProc struct {
	cmd     *exec.Cmd
	logFile *os.File
	waitCh  chan struct{}
}

type processCluster struct {
	t          *testing.T
	binPath    string
	rootDir    string
	ids        []string
	realAddrs  map[string]string
	clientAddr map[string]string
	adminAddr  map[string]string
	peersByID  map[string][]string
	clientPeer string
	snapThresh int
	exitErrs   atomic.Int64

	mu    sync.Mutex
	procs map[string]*serverProc
}

func newProcessCluster(t *testing.T, ids []string, realAddrs, clientAddr, adminAddr map[string]string, peersByID map[string][]string, snapThresh int) *processCluster {
	t.Helper()
	cp := make([]string, 0, len(ids))
	for _, id := range ids {
		cp = append(cp, fmt.Sprintf("%s=%s", id, clientAddr[id]))
	}
	pc := &processCluster{
		t:          t,
		binPath:    buildServerBinary(t),
		rootDir:    t.TempDir(),
		ids:        append([]string(nil), ids...),
		realAddrs:  realAddrs,
		clientAddr: clientAddr,
		adminAddr:  adminAddr,
		peersByID:  peersByID,
		clientPeer: strings.Join(cp, ","),
		snapThresh: snapThresh,
		procs:      make(map[string]*serverProc, len(ids)),
	}
	t.Cleanup(pc.StopAll)
	return pc
}

func (pc *processCluster) StartNode(id string) {
	pc.t.Helper()
	pc.mu.Lock()
	if pc.procs[id] != nil {
		pc.mu.Unlock()
		return
	}
	pc.mu.Unlock()

	dataDir := filepath.Join(pc.rootDir, "data", id)
	logPath := filepath.Join(pc.rootDir, fmt.Sprintf("%s-%d.log", id, time.Now().UnixNano()))
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec // test log path inside t.TempDir()
	require.NoError(pc.t, err)

	args := []string{
		"--node-id", id,
		"--raft-addr", pc.realAddrs[id],
		"--client-addr", pc.clientAddr[id],
		"--admin-addr", pc.adminAddr[id],
		"--peers", strings.Join(pc.peersByID[id], ","),
		"--client-peers", pc.clientPeer,
		"--data-dir", dataDir,
		"--bootstrap",
		"--heartbeat-interval", "30ms",
		"--election-timeout-min", "180ms",
		"--election-timeout-max", "360ms",
		"--snapshot-threshold", fmt.Sprintf("%d", pc.snapThresh),
		"--snapshot-retain", "2",
		"--wal-segment-size", "524288",
		"--fsync", "always",
		"--max-append-entries", "64",
		"--max-inflight-appends", "8",
		"--request-timeout", "2s",
		"--insecure-dev",
		"--log-level", "warn",
	}
	cmd := exec.Command(pc.binPath, args...) //nolint:gosec // binary built in buildServerBinary
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	require.NoError(pc.t, cmd.Start())

	waitCh := make(chan struct{})
	go func() {
		defer close(waitCh)
		defer closeQuietly(logFile)
		if waitErr := cmd.Wait(); waitErr != nil {
			pc.exitErrs.Add(1)
		}
	}()

	pc.mu.Lock()
	pc.procs[id] = &serverProc{
		cmd:     cmd,
		logFile: logFile,
		waitCh:  waitCh,
	}
	pc.mu.Unlock()
}

// KillNode terminates id abruptly via SIGKILL (os.Kill) without graceful shutdown.
func (pc *processCluster) KillNode(id string) {
	pc.t.Helper()
	pc.mu.Lock()
	sp := pc.procs[id]
	pc.procs[id] = nil
	pc.mu.Unlock()
	if sp == nil {
		return
	}
	if sp.cmd.Process != nil {
		if err := sp.cmd.Process.Kill(); err != nil {
			select {
			case <-sp.waitCh:
				return
			default:
				pc.t.Fatalf("SIGKILL node %s failed: %v", id, err)
			}
		}
	}
	<-sp.waitCh
}

// StopAll terminates all running child processes cleanly on test exit.
func (pc *processCluster) StopAll() {
	for _, id := range pc.ids {
		pc.mu.Lock()
		sp := pc.procs[id]
		pc.procs[id] = nil
		pc.mu.Unlock()
		if sp == nil {
			continue
		}
		if sp.cmd.Process != nil {
			if err := sp.cmd.Process.Kill(); err != nil {
				select {
				case <-sp.waitCh:
					continue
				default:
				}
			}
		}
		<-sp.waitCh
	}
}

// WaitLeader polls AdminService.Status across live nodes until a leader is found.
func (pc *processCluster) WaitLeader(timeout time.Duration) string {
	pc.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, id := range pc.ids {
			pc.mu.Lock()
			alive := pc.procs[id] != nil
			pc.mu.Unlock()
			if !alive {
				continue
			}
			conn, err := grpc.NewClient(pc.clientAddr[id], grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			st, stErr := raftkvv1.NewAdminServiceClient(conn).Status(ctx, &raftkvv1.StatusRequest{})
			cancel()
			closeQuietly(conn)
			if stErr == nil && st.GetRole() == "leader" && st.GetLeaderId() != "" {
				return st.GetLeaderId()
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	pc.t.Fatalf("no leader elected within %s", timeout)
	return ""
}
