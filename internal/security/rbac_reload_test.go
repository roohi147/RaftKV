package security

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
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
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestTokenStoreRBACExpiryRevocationAndLiveReload(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "tokens.yaml")

	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	nowMu := sync.Mutex{}
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	setNow := func(ts time.Time) {
		nowMu.Lock()
		now = ts
		nowMu.Unlock()
	}

	yamlV1 := `tokens:
  - id: reader-1
    token: read-secret-token
    role: read
  - id: writer-1
    token: write-secret-token
    role: write
    expires_at: "2026-12-30T13:00:00Z"
  - id: admin-1
    token: admin-secret-token
    roles: [admin]
  - id: already-revoked
    token: revoked-secret-token
    role: read
    revoked: true
`
	require.NoError(t, os.WriteFile(tokPath, []byte(yamlV1), 0o600))

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	store, err := NewTokenStore(tokPath, logger, nowFn)
	require.NoError(t, err)

	withTok := func(tok string) context.Context {
		return metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+tok))
	}

	// Read role: Get/Scan/ScanPrefix allowed; Put/Status denied.
	rCtx, err := store.AuthorizeContext(withTok("read-secret-token"), "/raftkv.v1.KVService/Get")
	require.NoError(t, err)
	id, ok := IdentityFromContext(rCtx)
	require.True(t, ok)
	require.Equal(t, "reader-1", id.TokenID)

	_, err = store.AuthorizeContext(withTok("read-secret-token"), "/raftkv.v1.KVService/ScanPrefix")
	require.NoError(t, err)
	_, err = store.AuthorizeContext(withTok("read-secret-token"), "/raftkv.v1.KVService/Put")
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = store.AuthorizeContext(withTok("read-secret-token"), "/raftkv.v1.AdminService/Status")
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Write role: Put/Txn allowed; Get/Status denied.
	_, err = store.AuthorizeContext(withTok("write-secret-token"), "/raftkv.v1.KVService/Put")
	require.NoError(t, err)
	_, err = store.AuthorizeContext(withTok("write-secret-token"), "/raftkv.v1.KVService/Txn")
	require.NoError(t, err)
	_, err = store.AuthorizeContext(withTok("write-secret-token"), "/raftkv.v1.KVService/Get")
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Admin role: AdminService/* allowed; KV writes denied unless granted; unknown method fails closed.
	_, err = store.AuthorizeContext(withTok("admin-secret-token"), "/raftkv.v1.AdminService/TriggerSnapshot")
	require.NoError(t, err)
	_, err = store.AuthorizeContext(withTok("admin-secret-token"), "/raftkv.v1.KVService/Delete")
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = store.AuthorizeContext(withTok("admin-secret-token"), "/raftkv.v1.Unknown/Method")
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Revoked token rejected immediately.
	_, err = store.AuthorizeContext(withTok("revoked-secret-token"), "/raftkv.v1.KVService/Get")
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// Expiry check: writer expires at 13:00Z.
	setNow(now.Add(61 * time.Minute))
	_, err = store.AuthorizeContext(withTok("write-secret-token"), "/raftkv.v1.KVService/Put")
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.Contains(t, err.Error(), "expired")

	// In-memory revocation of reader-1.
	require.True(t, store.Revoke("reader-1"))
	_, err = store.AuthorizeContext(withTok("read-secret-token"), "/raftkv.v1.KVService/Get")
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.Contains(t, err.Error(), "revoked")

	// Corrupt edit keeps old active admin token valid.
	require.NoError(t, os.WriteFile(tokPath, []byte("tokens:\n  - token: \"\"\n"), 0o600))
	require.Error(t, store.Reload())
	_, err = store.AuthorizeContext(withTok("admin-secret-token"), "/raftkv.v1.AdminService/Status")
	require.NoError(t, err)

	// Valid live rotation: old admin replaced by rotated-rw token without restart.
	yamlV2 := `tokens:
  - id: rw-rotated
    token: rotated-rw-secret
    roles: [read, write]
`
	require.NoError(t, os.WriteFile(tokPath, []byte(yamlV2), 0o600))
	require.NoError(t, store.Reload())

	_, err = store.AuthorizeContext(withTok("admin-secret-token"), "/raftkv.v1.AdminService/Status")
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = store.AuthorizeContext(withTok("rotated-rw-secret"), "/raftkv.v1.KVService/Get")
	require.NoError(t, err)
	_, err = store.AuthorizeContext(withTok("rotated-rw-secret"), "/raftkv.v1.KVService/Put")
	require.NoError(t, err)

	// Never log secret token strings.
	logged := logBuf.String()
	for _, secret := range []string{"read-secret-token", "write-secret-token", "admin-secret-token", "rotated-rw-secret"} {
		require.NotContains(t, logged, secret)
	}
}

func issueCertWithWindow(t *testing.T, dir, name string, caCert *x509.Certificate, caKey *ecdsa.PrivateKey, validFor time.Duration) (string, string, *big.Int) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(validFor),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"localhost", name},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &priv.PublicKey, caKey)
	require.NoError(t, err)

	certPath := filepath.Join(dir, name+".crt")
	keyPath := filepath.Join(dir, name+".key")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	keyDER, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certPath, keyPath, serial
}

func TestCertReloaderLiveRotationAndExpiryMonitoring(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	caPath, _, caCert, caKey := issueTestCert(t, dir, "ca", nil, nil, true)
	srvCertPath, srvKeyPath, srvCert1, _ := issueTestCert(t, dir, "srv", caCert, caKey, false)
	cliCertPath, cliKeyPath, _, _ := issueTestCert(t, dir, "cli", caCert, caKey, false)

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	reloader, err := NewCertReloader(caPath, srvCertPath, srvKeyPath, 48*time.Hour, nil, logger)
	require.NoError(t, err)
	st1 := reloader.Status()
	require.Equal(t, srvCert1.SerialNumber.String(), st1.LeafSerial)
	require.False(t, st1.Expired)
	// Leaf cert validity is 24h while warnWindow is 48h -> triggers expiry warning.
	require.True(t, st1.Warn)
	require.Contains(t, logBuf.String(), "expiring soon")

	srvTLS := reloader.ServerTLSConfig()
	lis, err := tls.Listen("tcp", "127.0.0.1:0", srvTLS)
	require.NoError(t, err)
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			conn, aerr := lis.Accept()
			if aerr != nil {
				return
			}
			if tlsConn, ok := conn.(*tls.Conn); ok {
				if herr := tlsConn.Handshake(); herr != nil {
					_ = herr
				}
			}
			if cerr := conn.Close(); cerr != nil {
				_ = cerr
			}
		}
	}()

	cliCreds, err := NewCertReloader(caPath, cliCertPath, cliKeyPath, time.Hour, nil, logger)
	require.NoError(t, err)

	// Dial 1 sees serial 1.
	conn1, err := tls.Dial("tcp", lis.Addr().String(), cliCreds.ClientTLSConfig("localhost"))
	require.NoError(t, err)
	require.Equal(t, srvCert1.SerialNumber, conn1.ConnectionState().PeerCertificates[0].SerialNumber)
	require.NoError(t, conn1.Close())

	// Rotate server cert on disk (advance modtime explicitly so same-second FS resolution detects update).
	rotCert, rotKey, serial2 := issueCertWithWindow(t, dir, "srv-rot", caCert, caKey, 72*time.Hour)
	certBytes, err := os.ReadFile(filepath.Clean(rotCert))
	require.NoError(t, err)
	keyBytes, err := os.ReadFile(filepath.Clean(rotKey))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Clean(srvCertPath), certBytes, 0o600)) //nolint:gosec // test temp dir path
	require.NoError(t, os.WriteFile(filepath.Clean(srvKeyPath), keyBytes, 0o600))   //nolint:gosec // test temp dir path
	future := time.Now().Add(2 * time.Second)
	require.NoError(t, os.Chtimes(srvCertPath, future, future))
	require.NoError(t, os.Chtimes(srvKeyPath, future, future))

	changed, err := reloader.Reload()
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, serial2.String(), reloader.Status().LeafSerial)

	// Dial 2 sees rotated serial 2 without restarting listener.
	conn2, err := tls.Dial("tcp", lis.Addr().String(), cliCreds.ClientTLSConfig("localhost"))
	require.NoError(t, err)
	require.Equal(t, serial2, conn2.ConnectionState().PeerCertificates[0].SerialNumber)
	require.NoError(t, conn2.Close())

	require.NoError(t, lis.Close())
	<-acceptDone
}

func TestRateAndConcurrencyLimitersAndAuditSanitization(t *testing.T) {
	t.Parallel()

	now := time.Unix(1700000000, 0)
	rl := NewRateLimiter(2.0, 2, func() time.Time { return now })

	require.True(t, rl.Allow("tok:a"))
	require.True(t, rl.Allow("tok:a"))
	require.False(t, rl.Allow("tok:a"))
	// Separate client unaffected.
	require.True(t, rl.Allow("tok:b"))
	// Advance 500ms -> +1 token at 2 rps.
	now = now.Add(500 * time.Millisecond)
	require.True(t, rl.Allow("tok:a"))

	cl := NewConcurrencyLimiter(2)
	require.True(t, cl.TryAcquire())
	require.True(t, cl.TryAcquire())
	require.False(t, cl.TryAcquire())
	cl.Release()
	require.True(t, cl.TryAcquire())
	cl.Release()
	cl.Release()

	var buf bytes.Buffer
	al := NewAuditLogger(slog.New(slog.NewJSONHandler(&buf, nil)))
	al.Log(AuditEvent{
		Actor:      "admin-1\ninjected",
		Roles:      []Role{RoleAdmin},
		Action:     "/raftkv.v1.AdminService/AddNode",
		RequestID:  "req-01",
		RemoteAddr: "127.0.0.1:5000",
		Outcome:    "allowed",
	})
	out := buf.String()
	require.Contains(t, out, `"audit":true`)
	require.Contains(t, out, "admin-1_injected")
	require.NotContains(t, out, "\ninjected")
}
