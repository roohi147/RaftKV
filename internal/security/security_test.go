package security

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func issueTestCert(t *testing.T, dir, name string, caCert *x509.Certificate, caKey *ecdsa.PrivateKey, isCA bool) (certPath, keyPath string, parsedCert *x509.Certificate, priv *ecdsa.PrivateKey) {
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

	parent := tmpl
	signerKey := priv
	if caCert != nil && caKey != nil {
		parent = caCert
		signerKey = caKey
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &priv.PublicKey, signerKey)
	require.NoError(t, err)

	parsedCert, err = x509.ParseCertificate(der)
	require.NoError(t, err)

	certPath = filepath.Join(dir, name+".crt")
	keyPath = filepath.Join(dir, name+".key")

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	require.NoError(t, os.WriteFile(certPath, certPEM, 0o600))

	keyDER, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	require.NoError(t, os.WriteFile(keyPath, keyPEM, 0o600))

	return certPath, keyPath, parsedCert, priv
}

func TestMTLSRejectsWrongCertAndOldTLS(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	caPath, _, caCert, caKey := issueTestCert(t, dir, "ca", nil, nil, true)
	srvCert, srvKey, _, _ := issueTestCert(t, dir, "server", caCert, caKey, false)
	cliCert, cliKey, _, _ := issueTestCert(t, dir, "client", caCert, caKey, false)

	// Rogue CA and client certificate not trusted by server's CA.
	_, _, rogueCACert, rogueCAKey := issueTestCert(t, dir, "rogue-ca", nil, nil, true)
	rogueCert, rogueKey, _, _ := issueTestCert(t, dir, "rogue-client", rogueCACert, rogueCAKey, false)

	srvTLS, err := LoadServerTLSConfig(caPath, srvCert, srvKey)
	require.NoError(t, err)
	require.Equal(t, uint16(tls.VersionTLS13), srvTLS.MinVersion)

	lis, err := tls.Listen("tcp", "127.0.0.1:0", srvTLS)
	require.NoError(t, err)

	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			conn, aErr := lis.Accept()
			if aErr != nil {
				return
			}
			var hsErr error
			if tlsConn, ok := conn.(*tls.Conn); ok {
				hsErr = tlsConn.Handshake()
			}
			if closeErr := conn.Close(); closeErr != nil && hsErr == nil {
				return
			}
		}
	}()

	addr := lis.Addr().String()

	// Valid TLS 1.3 mTLS succeeds.
	validClientTLS, err := LoadClientTLSConfig(caPath, cliCert, cliKey, "localhost")
	require.NoError(t, err)
	conn, err := tls.Dial("tcp", addr, validClientTLS)
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	// Untrusted client cert must be rejected by server handshake.
	rogueTLS, err := LoadClientTLSConfig(caPath, rogueCert, rogueKey, "localhost")
	require.NoError(t, err)
	rogueConn, rogueErr := tls.Dial("tcp", addr, rogueTLS)
	if rogueErr == nil {
		var buf [1]byte
		_, readErr := rogueConn.Read(buf[:])
		require.Error(t, readErr)
		require.NoError(t, rogueConn.Close())
	}

	// TLS 1.2 max version must be rejected.
	oldTLS, err := LoadClientTLSConfig(caPath, cliCert, cliKey, "localhost")
	require.NoError(t, err)
	oldTLS.MaxVersion = tls.VersionTLS12 //nolint:gosec // intentional downgrade test verifying TLS 1.3 minimum enforcement
	oldConn, oldErr := tls.Dial("tcp", addr, oldTLS)
	require.Error(t, oldErr)
	if oldConn != nil {
		require.NoError(t, oldConn.Close())
	}

	require.NoError(t, lis.Close())
	<-acceptDone
}

func TestLoadTokensAndConstantTimeAuth(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	emptyPath := filepath.Join(dir, "empty.txt")
	require.NoError(t, os.WriteFile(emptyPath, []byte("# comment only\n\n"), 0o600))
	_, err := LoadTokens(emptyPath)
	require.ErrorIs(t, err, ErrNoTokens)

	tokPath := filepath.Join(dir, "tokens.txt")
	require.NoError(t, os.WriteFile(tokPath, []byte("# dev tokens\nalpha-secret\nbeta-secret\n"), 0o600))
	tokens, err := LoadTokens(tokPath)
	require.NoError(t, err)
	require.Equal(t, []string{"alpha-secret", "beta-secret"}, tokens)

	authFn := TokenAuthFunc(tokens)

	// Missing metadata.
	err = authFn(context.Background(), "/raftkv.v1.KVService/Get")
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// Wrong scheme.
	ctxBasic := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Basic alpha-secret"))
	require.Equal(t, codes.Unauthenticated, status.Code(authFn(ctxBasic, "/m")))

	// Wrong token.
	ctxWrong := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer wrong-secret"))
	require.Equal(t, codes.Unauthenticated, status.Code(authFn(ctxWrong, "/m")))

	// Valid token succeeds.
	ctxValid := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer beta-secret"))
	require.NoError(t, authFn(ctxValid, "/m"))
}
