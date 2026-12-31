package integration_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/security"
	"github.com/roohi147/raftkv/internal/server"
	"github.com/roohi147/raftkv/internal/testutil"
	"github.com/roohi147/raftkv/pkg/client"
)

func genIntegrationCert(t *testing.T, dir, name string, caCert *x509.Certificate, caKey *ecdsa.PrivateKey, isCA bool) (certPath, keyPath string, parsed *x509.Certificate, priv *ecdsa.PrivateKey) {
	t.Helper()
	var err error
	priv, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"localhost", name},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	if isCA {
		tmpl.IsCA = true
		tmpl.BasicConstraintsValid = true
		tmpl.KeyUsage |= x509.KeyUsageCertSign
	}
	parent, signer := tmpl, priv
	if caCert != nil && caKey != nil {
		parent, signer = caCert, caKey
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &priv.PublicKey, signer)
	require.NoError(t, err)
	parsed, err = x509.ParseCertificate(der)
	require.NoError(t, err)

	certPath = filepath.Join(dir, name+".crt")
	keyPath = filepath.Join(dir, name+".key")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	keyDER, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certPath, keyPath, parsed, priv
}

func TestSecureThreeNodeClusterMTLSAndAuth(t *testing.T) {
	certDir := t.TempDir()
	caPath, _, caCert, caKey := genIntegrationCert(t, certDir, "ca", nil, nil, true)
	cliCert, cliKey, _, _ := genIntegrationCert(t, certDir, "client", caCert, caKey, false)
	_, _, rogueCACert, rogueCAKey := genIntegrationCert(t, certDir, "rogue-ca", nil, nil, true)
	rogueCert, rogueKey, _, _ := genIntegrationCert(t, certDir, "rogue", rogueCACert, rogueCAKey, false)

	const secretToken = "super-secret-bearer-token-value"
	const secretKVValue = "super-sensitive-kv-payload"

	ids := []string{"n1", "n2", "n3"}
	raftAddrs := make(map[string]string, 3)
	clientAddrs := make(map[string]string, 3)
	adminAddrs := make(map[string]string, 3)
	peers := make([]string, 3)
	for i, id := range ids {
		raftAddrs[id] = testutil.FreeAddr(t)
		clientAddrs[id] = testutil.FreeAddr(t)
		adminAddrs[id] = testutil.FreeAddr(t)
		peers[i] = fmt.Sprintf("%s=%s", id, raftAddrs[id])
	}

	var logBuf syncBuffer
	authFn := security.TokenAuthFunc([]string{secretToken})
	rootDir := t.TempDir()
	nodes := make(map[string]*server.NodeRuntime, 3)

	for _, id := range ids {
		nCert, nKey, _, _ := genIntegrationCert(t, certDir, id, caCert, caKey, false)
		srvCreds, err := security.NewServerCredentials(caPath, nCert, nKey)
		require.NoError(t, err)
		dialCreds, err := security.NewClientCredentials(caPath, nCert, nKey, "")
		require.NoError(t, err)

		cfg := config.Config{
			NodeID:                  id,
			RaftAddr:                raftAddrs[id],
			ClientAddr:              clientAddrs[id],
			AdminAddr:               adminAddrs[id],
			Peers:                   peers,
			DataDir:                 filepath.Join(rootDir, id),
			Bootstrap:               true,
			HeartbeatInterval:       35 * time.Millisecond,
			ElectionTimeoutMin:      200 * time.Millisecond,
			ElectionTimeoutMax:      400 * time.Millisecond,
			SnapshotThreshold:       10000,
			SnapshotRetain:          2,
			WALSegmentSize:          4 * 1024 * 1024,
			Fsync:                   "batch",
			MaxAppendEntries:        64,
			MaxAppendBytes:          config.DefaultMaxAppendBytes,
			MaxInflightAppends:      8,
			RaftRPCTimeout:          config.DefaultRaftRPCTimeout,
			RaftAppendTimeout:       config.DefaultRaftAppendTimeout,
			SnapshotProgressTimeout: config.DefaultSnapshotProgressTimeout,
			SnapshotInstallTimeout:  config.DefaultSnapshotInstallTimeout,
			RequestTimeout:          3 * time.Second,
			MaxKeyBytes:             1024,
			MaxValueBytes:           1024 * 1024,
			TLS: config.TLSConfig{
				Enabled:  true,
				CAFile:   caPath,
				CertFile: nCert,
				KeyFile:  nKey,
			},
			LogLevel:  "debug",
			LogFormat: "json",
		}
		require.NoError(t, cfg.Validate())

		logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})).With("node_id", id)
		rt, err := server.NewNodeRuntime(server.RuntimeOptions{
			Config:            cfg,
			ClientAddrs:       clientAddrs,
			Logger:            logger,
			PeerServerCreds:   srvCreds,
			PeerDialCreds:     dialCreds,
			ClientServerCreds: srvCreds,
			AuthFn:            authFn,
		})
		require.NoError(t, err)
		require.NoError(t, rt.Start())
		nodes[id] = rt
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			require.NoError(t, rt.Stop(ctx))
		})
	}

	require.Eventually(t, func() bool {
		for _, id := range ids {
			st, stErr := nodes[id].RaftNode().Status(context.Background())
			if stErr == nil && st.Role.String() == "leader" {
				return true
			}
		}
		return false
	}, 5*time.Second, 25*time.Millisecond)

	seeds := []string{clientAddrs["n1"], clientAddrs["n2"], clientAddrs["n3"]}

	// 1. Wrong client cert must be rejected at TLS handshake.
	rogueDialCreds, err := security.NewClientCredentials(caPath, rogueCert, rogueKey, "")
	require.NoError(t, err)
	rogueClient, err := client.New(client.Options{
		Addrs:       seeds,
		DialCreds:   rogueDialCreds,
		PerRPCCreds: security.NewBearerTokenCredentials(secretToken, true),
		BaseBackoff: 10 * time.Millisecond,
		MaxBackoff:  30 * time.Millisecond,
		MaxAttempts: 2,
		RPCTimeout:  500 * time.Millisecond,
	})
	require.NoError(t, err)
	_, _, rogueErr := rogueClient.Get(context.Background(), "k")
	require.Error(t, rogueErr)
	require.NoError(t, rogueClient.Close())

	// 2. Valid cert + missing/invalid token must be rejected with Unauthenticated.
	validDialCreds, err := security.NewClientCredentials(caPath, cliCert, cliKey, "")
	require.NoError(t, err)
	unauthClient, err := client.New(client.Options{
		Addrs:       seeds,
		DialCreds:   validDialCreds,
		PerRPCCreds: security.NewBearerTokenCredentials("wrong-token", true),
		MaxAttempts: 2,
		RPCTimeout:  500 * time.Millisecond,
	})
	require.NoError(t, err)
	_, unauthErr := unauthClient.Put(context.Background(), "k", []byte("v"))
	require.Equal(t, codes.Unauthenticated, status.Code(unauthErr))
	require.NoError(t, unauthClient.Close())

	// 3. Valid mTLS + valid bearer token succeeds end-to-end.
	okClient, err := client.New(client.Options{
		Addrs:       seeds,
		DialCreds:   validDialCreds,
		PerRPCCreds: security.NewBearerTokenCredentials(secretToken, true),
		BaseBackoff: 15 * time.Millisecond,
		MaxBackoff:  100 * time.Millisecond,
		MaxAttempts: 5,
	})
	require.NoError(t, err)
	_, err = okClient.Put(context.Background(), "secure-key", []byte(secretKVValue))
	require.NoError(t, err)
	got, found, err := okClient.Get(context.Background(), "secure-key")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, secretKVValue, string(got))
	require.NoError(t, okClient.Close())

	// Verify logs never expose secrets, values, or private key material.
	logged := logBuf.String()
	require.NotContains(t, logged, secretToken)
	require.NotContains(t, logged, secretKVValue)
	require.NotContains(t, logged, "BEGIN EC PRIVATE KEY")
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}
