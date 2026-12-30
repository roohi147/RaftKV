package security

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/credentials"
)

// CertStatus reports leaf and CA certificate validity and remaining lifetime.
type CertStatus struct {
	LeafSubject   string        `json:"leaf_subject"`
	LeafSerial    string        `json:"leaf_serial"`
	LeafNotAfter  time.Time     `json:"leaf_not_after"`
	LeafRemaining time.Duration `json:"leaf_remaining"`
	CANotAfter    time.Time     `json:"ca_not_after"`
	CARemaining   time.Duration `json:"ca_remaining"`
	Warn          bool          `json:"warn"`
	Expired       bool          `json:"expired"`
	LoadedAt      time.Time     `json:"loaded_at"`
}

type certBundle struct {
	caPool    *x509.CertPool
	caNotAftr time.Time
	cert      tls.Certificate
	leaf      *x509.Certificate
	caMod     time.Time
	certMod   time.Time
	keyMod    time.Time
	loadedAt  time.Time
}

// CertReloader maintains hot-reloadable mTLS keypairs and CA pools with expiration monitoring.
type CertReloader struct {
	caFile     string
	certFile   string
	keyFile    string
	warnWindow time.Duration
	nowFn      func() time.Time
	logger     *slog.Logger

	bundle atomic.Pointer[certBundle]
	mu     sync.Mutex
}

// NewCertReloader loads the initial CA/cert/key material and prepares live certificate rotation.
func NewCertReloader(caFile, certFile, keyFile string, warnWindow time.Duration, nowFn func() time.Time, logger *slog.Logger) (*CertReloader, error) {
	if caFile == "" || certFile == "" || keyFile == "" {
		return nil, errors.New("security: ca_file, cert_file, and key_file are required")
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}
	r := &CertReloader{
		caFile:     filepath.Clean(caFile),
		certFile:   filepath.Clean(certFile),
		keyFile:    filepath.Clean(keyFile),
		warnWindow: warnWindow,
		nowFn:      nowFn,
		logger:     logger,
	}
	if _, err := r.Reload(); err != nil {
		return nil, err
	}
	return r, nil
}

// Reload re-reads CA, cert, and key files and atomically swaps active TLS material if valid.
// Errors keep the previously valid bundle active.
func (r *CertReloader) Reload() (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	caStat, err := os.Stat(r.caFile)
	if err != nil {
		return false, fmt.Errorf("security: stat ca file: %w", err)
	}
	certStat, err := os.Stat(r.certFile)
	if err != nil {
		return false, fmt.Errorf("security: stat cert file: %w", err)
	}
	keyStat, err := os.Stat(r.keyFile)
	if err != nil {
		return false, fmt.Errorf("security: stat key file: %w", err)
	}

	cur := r.bundle.Load()
	if cur != nil &&
		caStat.ModTime().Equal(cur.caMod) &&
		certStat.ModTime().Equal(cur.certMod) &&
		keyStat.ModTime().Equal(cur.keyMod) {
		return false, nil
	}

	caPool, caNotAfter, err := loadCertPoolWithExpiry(r.caFile)
	if err != nil {
		return false, err
	}
	keyPair, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return false, fmt.Errorf("security: load keypair: %w", err)
	}
	if len(keyPair.Certificate) == 0 {
		return false, errors.New("security: keypair contains no certificates")
	}
	leaf, err := x509.ParseCertificate(keyPair.Certificate[0])
	if err != nil {
		return false, fmt.Errorf("security: parse leaf certificate: %w", err)
	}
	keyPair.Leaf = leaf

	next := &certBundle{
		caPool:    caPool,
		caNotAftr: caNotAfter,
		cert:      keyPair,
		leaf:      leaf,
		caMod:     caStat.ModTime(),
		certMod:   certStat.ModTime(),
		keyMod:    keyStat.ModTime(),
		loadedAt:  r.nowFn(),
	}
	r.bundle.Store(next)
	r.checkAndLogExpiry(next)
	if cur != nil {
		r.logger.Info("security TLS certificates reloaded",
			"audit", true,
			"subject", leaf.Subject.CommonName,
			"serial", leaf.SerialNumber.String(),
			"not_after", leaf.NotAfter.UTC().Format(time.RFC3339),
		)
	}
	return true, nil
}

// Status computes remaining validity for the active leaf and CA certificates.
func (r *CertReloader) Status() CertStatus {
	b := r.bundle.Load()
	if b == nil || b.leaf == nil {
		return CertStatus{}
	}
	now := r.nowFn()
	leafRem := b.leaf.NotAfter.Sub(now)
	caRem := b.caNotAftr.Sub(now)
	expired := leafRem <= 0 || (!b.caNotAftr.IsZero() && caRem <= 0)
	warn := expired || (r.warnWindow > 0 && (leafRem <= r.warnWindow || (!b.caNotAftr.IsZero() && caRem <= r.warnWindow)))
	return CertStatus{
		LeafSubject:   b.leaf.Subject.CommonName,
		LeafSerial:    b.leaf.SerialNumber.String(),
		LeafNotAfter:  b.leaf.NotAfter.UTC(),
		LeafRemaining: leafRem,
		CANotAfter:    b.caNotAftr.UTC(),
		CARemaining:   caRem,
		Warn:          warn,
		Expired:       expired,
		LoadedAt:      b.loadedAt.UTC(),
	}
}

// Watch polls certificate files and triggers live reload plus expiry checks until ctx is cancelled.
func (r *CertReloader) Watch(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			changed, err := r.Reload()
			if err != nil {
				r.logger.Warn("security TLS certificate reload failed; keeping active certs", "err", err)
			}
			if !changed {
				if b := r.bundle.Load(); b != nil {
					r.checkAndLogExpiry(b)
				}
			}
		}
	}
}

// ServerTLSConfig returns a TLS 1.3 mTLS server config whose certs and ClientCAs reflect reloads dynamically.
func (r *CertReloader) ServerTLSConfig() *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		ClientAuth: tls.RequireAndVerifyClientCert,
		GetConfigForClient: func(_ *tls.ClientHelloInfo) (*tls.Config, error) {
			b := r.bundle.Load()
			if b == nil {
				return nil, errors.New("security: no TLS bundle loaded")
			}
			return &tls.Config{
				MinVersion:   tls.VersionTLS13,
				ClientAuth:   tls.RequireAndVerifyClientCert,
				ClientCAs:    b.caPool,
				Certificates: []tls.Certificate{b.cert},
			}, nil
		},
	}
}

// ClientTLSConfig returns a TLS 1.3 client config populated from the latest reloaded certs and RootCAs.
func (r *CertReloader) ClientTLSConfig(serverName string) *tls.Config {
	b := r.bundle.Load()
	if b == nil {
		return &tls.Config{
			MinVersion: tls.VersionTLS13,
			ServerName: serverName,
		}
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		RootCAs:      b.caPool,
		ServerName:   serverName,
		Certificates: []tls.Certificate{b.cert},
	}
}

// ServerCredentials returns live-reloading gRPC server mTLS TransportCredentials.
func (r *CertReloader) ServerCredentials() credentials.TransportCredentials {
	return credentials.NewTLS(r.ServerTLSConfig())
}

// ClientCredentials returns live-reloading gRPC client mTLS TransportCredentials.
func (r *CertReloader) ClientCredentials(serverName string) credentials.TransportCredentials {
	return &reloadingClientCreds{
		reloader:   r,
		serverName: serverName,
	}
}

type reloadingClientCreds struct {
	reloader   *CertReloader
	serverName string
}

func (c *reloadingClientCreds) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return credentials.NewTLS(c.reloader.ClientTLSConfig(c.serverName)).ClientHandshake(ctx, authority, rawConn)
}

func (c *reloadingClientCreds) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return credentials.NewTLS(c.reloader.ServerTLSConfig()).ServerHandshake(rawConn)
}

func (c *reloadingClientCreds) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{
		SecurityProtocol: "tls",
	}
}

func (c *reloadingClientCreds) Clone() credentials.TransportCredentials {
	return &reloadingClientCreds{reloader: c.reloader, serverName: c.serverName}
}

func (c *reloadingClientCreds) OverrideServerName(serverNameOverride string) error {
	c.serverName = serverNameOverride
	return nil
}

func (r *CertReloader) checkAndLogExpiry(b *certBundle) {
	now := r.nowFn()
	leafRem := b.leaf.NotAfter.Sub(now)
	caRem := b.caNotAftr.Sub(now)
	if leafRem <= 0 {
		r.logger.Error("security TLS leaf certificate EXPIRED",
			"subject", b.leaf.Subject.CommonName,
			"serial", b.leaf.SerialNumber.String(),
			"not_after", b.leaf.NotAfter.UTC().Format(time.RFC3339),
		)
	} else if r.warnWindow > 0 && leafRem <= r.warnWindow {
		r.logger.Warn("security TLS leaf certificate expiring soon",
			"subject", b.leaf.Subject.CommonName,
			"serial", b.leaf.SerialNumber.String(),
			"remaining", leafRem.Round(time.Second).String(),
			"not_after", b.leaf.NotAfter.UTC().Format(time.RFC3339),
		)
	}
	if !b.caNotAftr.IsZero() {
		if caRem <= 0 {
			r.logger.Error("security TLS CA certificate EXPIRED",
				"not_after", b.caNotAftr.UTC().Format(time.RFC3339),
			)
		} else if r.warnWindow > 0 && caRem <= r.warnWindow {
			r.logger.Warn("security TLS CA certificate expiring soon",
				"remaining", caRem.Round(time.Second).String(),
				"not_after", b.caNotAftr.UTC().Format(time.RFC3339),
			)
		}
	}
}

func loadCertPoolWithExpiry(caFile string) (*x509.CertPool, time.Time, error) {
	pemData, err := os.ReadFile(filepath.Clean(caFile)) //nolint:gosec // operator-configured TLS CA file path
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("security: read ca file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		return nil, time.Time{}, fmt.Errorf("security: no valid certificates parsed from %s", caFile)
	}
	var earliestCA time.Time
	rest := pemData
	for len(rest) > 0 {
		var blk *pem.Block
		blk, rest = pem.Decode(rest)
		if blk == nil {
			break
		}
		if blk.Type != "CERTIFICATE" {
			continue
		}
		cert, perr := x509.ParseCertificate(blk.Bytes)
		if perr != nil {
			continue
		}
		if earliestCA.IsZero() || cert.NotAfter.Before(earliestCA) {
			earliestCA = cert.NotAfter
		}
	}
	return pool, earliestCA, nil
}
