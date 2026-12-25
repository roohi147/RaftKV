package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/raft"
	"github.com/roohi147/raftkv/internal/server"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type fakeRaftLifecycle struct {
	doneCh   chan struct{}
	fatalErr error
}

func (f *fakeRaftLifecycle) Done() <-chan struct{} { return f.doneCh }
func (f *fakeRaftLifecycle) FatalError() error     { return f.fatalErr }

func TestAwaitShutdownOnFatalRaftError(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	fatal := errors.Join(raft.ErrStorageFailure, errors.New("disk write failed"))
	rl := &fakeRaftLifecycle{
		doneCh:   make(chan struct{}),
		fatalErr: fatal,
	}
	close(rl.doneCh)

	var stopCalled bool
	var stopDeadline time.Duration
	stopFn := func(ctx context.Context) error {
		stopCalled = true
		dl, ok := ctx.Deadline()
		require.True(t, ok, "stop context should have a short timeout")
		stopDeadline = time.Until(dl)
		return nil
	}

	sigCh := make(chan os.Signal, 1)
	err := awaitShutdown(rl, stopFn, logger, sigCh)
	require.ErrorIs(t, err, raft.ErrStorageFailure)
	require.True(t, stopCalled)
	require.LessOrEqual(t, stopDeadline, 5*time.Second)
	require.Greater(t, stopDeadline, 3*time.Second)
	require.Contains(t, logBuf.String(), "raft node fail-stopped")
	require.Contains(t, logBuf.String(), raft.ErrStorageFailure.Error())
}

func TestExecuteExitCodeOnError(t *testing.T) {
	t.Parallel()

	var errBuf bytes.Buffer
	code := execute([]string{"--node-id"}, func(string) string { return "" }, &errBuf)
	require.Equal(t, 1, code)
	require.Contains(t, errBuf.String(), "raftkv-server:")
}

func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	return addr
}

func TestAwaitShutdownRealRuntimeOnSignal(t *testing.T) {
	t.Parallel()

	raftAddr := freeAddr(t)
	cfg := config.Default()
	cfg.NodeID = "n1"
	cfg.RaftAddr = raftAddr
	cfg.ClientAddr = "127.0.0.1:0"
	cfg.AdminAddr = "127.0.0.1:0"
	cfg.Peers = []string{"n1=" + raftAddr}
	cfg.Bootstrap = true
	cfg.InsecureDev = true
	cfg.TLS.Enabled = false
	cfg.DataDir = filepath.Join(t.TempDir(), "n1")
	require.NoError(t, cfg.Validate())

	rt, err := server.NewNodeRuntime(server.RuntimeOptions{
		Config: cfg,
		Logger: slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)),
	})
	require.NoError(t, err)
	require.NoError(t, rt.Start())

	sigCh := make(chan os.Signal, 1)
	errCh := make(chan error, 1)
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	go func() {
		errCh <- awaitShutdown(rt.RaftNode(), rt.Stop, logger, sigCh)
	}()

	sigCh <- syscall.SIGTERM
	require.NoError(t, <-errCh)
	require.Contains(t, logBuf.String(), "shutting down raftkv-server")
}
