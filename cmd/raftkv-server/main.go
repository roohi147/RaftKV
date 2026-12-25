// Command raftkv-server runs a RaftKV consensus and storage node.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/security"
	"github.com/roohi147/raftkv/internal/server"
)

var version = "dev"

type raftLifecycle interface {
	Done() <-chan struct{}
	FatalError() error
}

func main() {
	os.Exit(execute(os.Args[1:], os.Getenv, os.Stderr))
}

func execute(args []string, getenv func(string) string, errOut io.Writer) int {
	if err := run(args, getenv); err != nil {
		if _, writeErr := fmt.Fprintf(errOut, "raftkv-server: %v\n", err); writeErr != nil {
			return 1
		}
		return 1
	}
	return 0
}

func run(args []string, getenv func(string) string) error {
	cfg, err := config.Load(args, getenv)
	if err != nil {
		return err
	}

	logger := newLogger(cfg)
	if cfg.InsecureDev {
		logger.Warn("SECURITY WARNING: TLS is DISABLED via --insecure-dev; do not use in production")
	}

	if cfg.RestoreFile != "" {
		if resErr := server.RestoreFromBackup(cfg.DataDir, cfg.NodeID, cfg.RaftAddr, cfg.RestoreFile); resErr != nil {
			return resErr
		}
		logger.Info("restored single-node state from backup", "restore_file", cfg.RestoreFile)
	}

	rtOpts := server.RuntimeOptions{
		Config: cfg,
		Logger: logger,
	}

	if cfg.TLS.Enabled && !cfg.InsecureDev {
		srvCreds, tlsErr := security.NewServerCredentials(cfg.TLS.CAFile, cfg.TLS.CertFile, cfg.TLS.KeyFile)
		if tlsErr != nil {
			return tlsErr
		}
		dialCreds, dialErr := security.NewClientCredentials(cfg.TLS.CAFile, cfg.TLS.CertFile, cfg.TLS.KeyFile, "")
		if dialErr != nil {
			return dialErr
		}
		rtOpts.PeerServerCreds = srvCreds
		rtOpts.ClientServerCreds = srvCreds
		rtOpts.PeerDialCreds = dialCreds
	}

	if cfg.Auth.TokenFile != "" {
		tokens, tokErr := security.LoadTokens(cfg.Auth.TokenFile)
		if tokErr != nil {
			return tokErr
		}
		rtOpts.AuthFn = security.TokenAuthFunc(tokens)
	}

	rt, err := server.NewNodeRuntime(rtOpts)
	if err != nil {
		return err
	}
	if err := rt.Start(); err != nil {
		return err
	}

	logger.Info("raftkv-server started",
		"version", version,
		"admin_addr", rt.AdminAddr(),
		"raft_addr", rt.RaftAddr(),
		"client_addr", rt.ClientAddr(),
		"data_dir", cfg.DataDir,
		"tls_enabled", cfg.TLS.Enabled && !cfg.InsecureDev,
		"auth_enabled", cfg.Auth.TokenFile != "",
	)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	return awaitShutdown(rt.RaftNode(), rt.Stop, logger, sigCh)
}

func awaitShutdown(raftNode raftLifecycle, stopFn func(context.Context) error, logger *slog.Logger, sigCh <-chan os.Signal) error {
	select {
	case sig := <-sigCh:
		logger.Info("shutting down raftkv-server", "signal", sig.String())
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return stopFn(ctx)
	case <-raftNode.Done():
		fatalErr := raftNode.FatalError()
		if fatalErr != nil {
			logger.Error("raft node fail-stopped; exiting for restart", "err", fatalErr)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if stopErr := stopFn(ctx); stopErr != nil {
				logger.Error("failed to stop runtime after fatal raft error", "err", stopErr)
			}
			cancel()
			return fatalErr
		}
		return nil
	}
}

func newLogger(cfg config.Config) *slog.Logger {
	var level slog.Level
	switch cfg.LogLevel {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if cfg.LogFormat == "text" {
		handler = slog.NewTextHandler(os.Stdout, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}
	return slog.New(handler).With("node_id", cfg.NodeID)
}
