// Package security provides TLS 1.3 mTLS credential loading and constant-time
// bearer token authentication for RaftKV peer and client RPCs.
package security

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ErrNoTokens indicates a token file contained zero valid bearer tokens.
var ErrNoTokens = errors.New("security: no bearer tokens configured")

// LoadServerTLSConfig loads a mutual-TLS server configuration enforcing TLS 1.3
// minimum version and client certificate verification against caFile.
func LoadServerTLSConfig(caFile, certFile, keyFile string) (*tls.Config, error) {
	if caFile == "" || certFile == "" || keyFile == "" {
		return nil, errors.New("security: ca_file, cert_file, and key_file are required for server mTLS")
	}
	caPool, err := loadCertPool(caFile)
	if err != nil {
		return nil, err
	}
	cert, err := tls.LoadX509KeyPair(filepath.Clean(certFile), filepath.Clean(keyFile))
	if err != nil {
		return nil, fmt.Errorf("security: load server keypair: %w", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    caPool,
		Certificates: []tls.Certificate{cert},
	}, nil
}

// LoadClientTLSConfig loads a TLS 1.3 client configuration trusting caFile,
// optionally presenting certFile/keyFile for mTLS.
func LoadClientTLSConfig(caFile, certFile, keyFile, serverName string) (*tls.Config, error) {
	if caFile == "" {
		return nil, errors.New("security: ca_file is required for TLS client")
	}
	caPool, err := loadCertPool(caFile)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    caPool,
		ServerName: serverName,
	}
	if certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return nil, errors.New("security: both cert_file and key_file must be set for client mTLS")
		}
		cert, pairErr := tls.LoadX509KeyPair(filepath.Clean(certFile), filepath.Clean(keyFile))
		if pairErr != nil {
			return nil, fmt.Errorf("security: load client keypair: %w", pairErr)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

// NewServerCredentials returns gRPC mTLS server TransportCredentials.
func NewServerCredentials(caFile, certFile, keyFile string) (credentials.TransportCredentials, error) {
	cfg, err := LoadServerTLSConfig(caFile, certFile, keyFile)
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(cfg), nil
}

// NewClientCredentials returns gRPC TLS 1.3 client TransportCredentials.
func NewClientCredentials(caFile, certFile, keyFile, serverName string) (credentials.TransportCredentials, error) {
	cfg, err := LoadClientTLSConfig(caFile, certFile, keyFile, serverName)
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(cfg), nil
}

// LoadTokens reads newline-delimited bearer tokens from path (ignoring empty
// lines and '#' comments).
func LoadTokens(path string) ([]string, error) {
	if path == "" {
		return nil, errors.New("security: token file path is empty")
	}
	raw, err := os.ReadFile(filepath.Clean(path)) //nolint:gosec // operator-configured auth.token_file path
	if err != nil {
		return nil, fmt.Errorf("security: read token file: %w", err)
	}
	var tokens []string
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		tokens = append(tokens, line)
	}
	if len(tokens) == 0 {
		return nil, ErrNoTokens
	}
	return tokens, nil
}

// TokenAuthFunc returns an authentication check suitable for server
// interceptors that verifies "authorization: Bearer <token>" metadata in
// constant time without leaking token values or position.
func TokenAuthFunc(tokens []string) func(ctx context.Context, fullMethod string) error {
	allowed := append([]string(nil), tokens...)
	return func(ctx context.Context, _ string) error {
		if len(allowed) == 0 {
			return status.Error(codes.Unauthenticated, "no tokens configured")
		}
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return status.Error(codes.Unauthenticated, "missing authorization metadata")
		}
		vals := md.Get("authorization")
		if len(vals) == 0 {
			return status.Error(codes.Unauthenticated, "missing authorization token")
		}
		token, hasBearer := extractBearer(vals[0])
		if !hasBearer || token == "" {
			return status.Error(codes.Unauthenticated, "invalid authorization scheme")
		}

		candidate := []byte(token)
		matched := 0
		for _, valid := range allowed {
			matched |= subtle.ConstantTimeCompare(candidate, []byte(valid))
		}
		if matched != 1 {
			return status.Error(codes.Unauthenticated, "invalid bearer token")
		}
		return nil
	}
}

// BearerTokenCredentials implements grpc credentials.PerRPCCredentials to send
// a bearer token on every outgoing client/admin RPC.
type BearerTokenCredentials struct {
	token      string
	requireTLS bool
}

// NewBearerTokenCredentials constructs PerRPCCredentials attaching token as
// "authorization: Bearer <token>".
func NewBearerTokenCredentials(token string, requireTLS bool) credentials.PerRPCCredentials {
	return &BearerTokenCredentials{
		token:      strings.TrimSpace(token),
		requireTLS: requireTLS,
	}
}

// GetRequestMetadata attaches the Bearer authorization header cleanly.
func (b *BearerTokenCredentials) GetRequestMetadata(_ context.Context, _ ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": "Bearer " + b.token,
	}, nil
}

// RequireTransportSecurity reports whether TLS is required before transmitting the token.
func (b *BearerTokenCredentials) RequireTransportSecurity() bool {
	return b.requireTLS
}

func extractBearer(header string) (string, bool) {
	const prefix = "bearer "
	if len(header) < len(prefix) {
		return "", false
	}
	if !strings.EqualFold(header[:len(prefix)], prefix) {
		return "", false
	}
	return strings.TrimSpace(header[len(prefix):]), true
}

func loadCertPool(caFile string) (*x509.CertPool, error) {
	pemData, err := os.ReadFile(filepath.Clean(caFile)) //nolint:gosec // operator-configured TLS CA file path
	if err != nil {
		return nil, fmt.Errorf("security: read ca file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		return nil, fmt.Errorf("security: no valid certificates parsed from %s", caFile)
	}
	return pool, nil
}
