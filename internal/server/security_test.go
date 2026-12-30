package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/security"
)

func TestSecurityRBACTokenRotationRateLimitAndAdminHTTP(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	tokPath := filepath.Join(dir, "tokens.yaml")
	require.NoError(t, os.WriteFile(tokPath, []byte(`tokens:
  - id: reader-tok
    token: sec-read-1
    role: read
  - id: writer-tok
    token: sec-write-1
    role: write
  - id: admin-tok
    token: sec-admin-1
    role: admin
`), 0o600))

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	tokStore, err := security.NewTokenStore(tokPath, logger, nil)
	require.NoError(t, err)
	auditLogger := security.NewAuditLogger(logger)

	pLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	raftAddr := pLis.Addr().String()
	require.NoError(t, pLis.Close())

	cfg := config.Default()
	cfg.NodeID = "n1"
	cfg.RaftAddr = raftAddr
	cfg.ClientAddr = "127.0.0.1:0"
	cfg.AdminAddr = "127.0.0.1:0"
	cfg.DataDir = filepath.Join(dir, "data")
	cfg.Peers = []string{"n1=" + raftAddr}
	cfg.Bootstrap = true
	cfg.InsecureDev = true
	cfg.TLS.Enabled = false
	cfg.ElectionTimeoutMin = 120 * time.Millisecond
	cfg.ElectionTimeoutMax = 240 * time.Millisecond
	cfg.HeartbeatInterval = 20 * time.Millisecond
	cfg.Auth = config.AuthConfig{
		TokenFile:             tokPath,
		TokenReloadInterval:   0,
		ProtectAdminHTTP:      true,
		RateLimitRPS:          20,
		RateLimitBurst:        4,
		MaxConcurrentRequests: 8,
	}
	require.NoError(t, cfg.Validate())

	rt, err := NewNodeRuntime(RuntimeOptions{
		Config:      cfg,
		Logger:      logger,
		TokenStore:  tokStore,
		AuditLogger: auditLogger,
	})
	require.NoError(t, err)
	require.NoError(t, rt.Start())
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, rt.Stop(sctx))
	}()

	// Wait for single-node election.
	require.Eventually(t, func() bool {
		st, serr := rt.RaftNode().Status(context.Background())
		return serr == nil && st.Role.String() == "leader"
	}, 3*time.Second, 20*time.Millisecond)

	dialWithTok := func(tok string) *grpc.ClientConn {
		opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
		if tok != "" {
			opts = append(opts, grpc.WithPerRPCCredentials(security.NewBearerTokenCredentials(tok, false)))
		}
		cc, derr := grpc.NewClient(rt.ClientAddr(), opts...)
		require.NoError(t, derr)
		return cc
	}

	unauthCC := dialWithTok("")
	defer func() { require.NoError(t, unauthCC.Close()) }()
	readCC := dialWithTok("sec-read-1")
	defer func() { require.NoError(t, readCC.Close()) }()
	writeCC := dialWithTok("sec-write-1")
	defer func() { require.NoError(t, writeCC.Close()) }()
	adminCC := dialWithTok("sec-admin-1")
	defer func() { require.NoError(t, adminCC.Close()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Unauthenticated -> Unauthenticated.
	_, err = raftkvv1.NewKVServiceClient(unauthCC).Get(ctx, &raftkvv1.GetRequest{Key: "k1"})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// Read role denied write/admin; Write role allowed Put; Read role reads Put back.
	_, err = raftkvv1.NewKVServiceClient(readCC).Put(ctx, &raftkvv1.PutRequest{Key: "k1", Value: []byte("v1")})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	_, err = raftkvv1.NewKVServiceClient(writeCC).Put(ctx, &raftkvv1.PutRequest{Key: "k1", Value: []byte("v1")})
	require.NoError(t, err)

	_, err = raftkvv1.NewKVServiceClient(writeCC).Get(ctx, &raftkvv1.GetRequest{Key: "k1"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	gresp, err := raftkvv1.NewKVServiceClient(readCC).Get(ctx, &raftkvv1.GetRequest{Key: "k1"})
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), gresp.GetValue())

	// Admin role can call Status; read role cannot.
	_, err = raftkvv1.NewAdminServiceClient(readCC).Status(ctx, &raftkvv1.StatusRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	stResp, err := raftkvv1.NewAdminServiceClient(adminCC).Status(ctx, &raftkvv1.StatusRequest{})
	require.NoError(t, err)
	require.Equal(t, "n1", stResp.GetNodeId())

	// HTTP Admin protections: /healthz open, /metrics requires read|admin, /admin/reload requires admin.
	httpClient := &http.Client{Timeout: 2 * time.Second}
	defer httpClient.CloseIdleConnections()
	adminBase := "http://" + rt.AdminAddr()

	doHTTP := func(method, path, tok string) int {
		req, rerr := http.NewRequestWithContext(ctx, method, adminBase+path, nil)
		require.NoError(t, rerr)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		resp, herr := httpClient.Do(req)
		require.NoError(t, herr)
		_, cerr := io.Copy(io.Discard, resp.Body)
		require.NoError(t, cerr)
		require.NoError(t, resp.Body.Close())
		return resp.StatusCode
	}

	require.Equal(t, http.StatusOK, doHTTP(http.MethodGet, "/healthz", ""))
	require.Equal(t, http.StatusUnauthorized, doHTTP(http.MethodGet, "/metrics", ""))
	require.Equal(t, http.StatusForbidden, doHTTP(http.MethodGet, "/metrics", "sec-write-1"))
	require.Equal(t, http.StatusOK, doHTTP(http.MethodGet, "/metrics", "sec-read-1"))
	require.Equal(t, http.StatusForbidden, doHTTP(http.MethodPost, "/admin/reload", "sec-read-1"))

	// Rotate token file on disk and trigger reload via HTTP POST /admin/reload with admin token.
	require.NoError(t, os.WriteFile(tokPath, []byte(`tokens:
  - id: rotated-admin
    token: sec-admin-2
    roles: [read, write, admin]
`), 0o600))
	require.Equal(t, http.StatusOK, doHTTP(http.MethodPost, "/admin/reload", "sec-admin-1"))

	// Old token rejected, new rotated token works without node restart.
	_, err = raftkvv1.NewKVServiceClient(readCC).Get(ctx, &raftkvv1.GetRequest{Key: "k1"})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	rotCC := dialWithTok("sec-admin-2")
	defer func() { require.NoError(t, rotCC.Close()) }()
	gresp2, err := raftkvv1.NewKVServiceClient(rotCC).Get(ctx, &raftkvv1.GetRequest{Key: "k1"})
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), gresp2.GetValue())

	// Exhaust burst (4) rapidly with rotated token -> triggers ResourceExhausted rate limit.
	var limited bool
	for range 12 {
		if _, gerr := raftkvv1.NewKVServiceClient(rotCC).Get(ctx, &raftkvv1.GetRequest{Key: "k1"}); status.Code(gerr) == codes.ResourceExhausted {
			limited = true
			break
		}
	}
	require.True(t, limited, "expected burst requests to trigger per-client rate limiter")

	// Verify audit events logged for AdminService RPC & reload without ever leaking tokens.
	var sawAdminStatusAudit bool
	for _, line := range bytes.Split(logBuf.Bytes(), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var rec map[string]any
		if json.Unmarshal(line, &rec) == nil {
			if rec["audit"] == true && rec["action"] == "/raftkv.v1.AdminService/Status" {
				sawAdminStatusAudit = true
			}
		}
	}
	require.True(t, sawAdminStatusAudit)
	for _, secret := range []string{"sec-read-1", "sec-write-1", "sec-admin-1", "sec-admin-2"} {
		require.NotContains(t, logBuf.String(), secret)
	}
}
