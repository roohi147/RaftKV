package security

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gopkg.in/yaml.v3"
)

// Role identifies a coarse authorization capability for RaftKV APIs.
type Role string

const (
	// RoleRead authorizes read-only KV queries (Get, Scan, ScanPrefix) and metrics scraping.
	RoleRead Role = "read"
	// RoleWrite authorizes state-mutating KV operations (Put, Delete, CompareAndSwap, Txn).
	RoleWrite Role = "write"
	// RoleAdmin authorizes cluster administration, snapshots, backups, and security reloads.
	RoleAdmin Role = "admin"
)

// ErrInvalidTokenFile indicates malformed RBAC/expiry token configuration.
var ErrInvalidTokenFile = errors.New("security: invalid token file")

// AuthIdentity describes the authenticated caller attached to a request context.
// It deliberately excludes raw secret token material.
type AuthIdentity struct {
	TokenID string
	Roles   []Role
}

type authIdentityKey struct{}

// WithAuthIdentity attaches id to ctx without storing sensitive credentials.
func WithAuthIdentity(ctx context.Context, id AuthIdentity) context.Context {
	cp := AuthIdentity{
		TokenID: id.TokenID,
		Roles:   append([]Role(nil), id.Roles...),
	}
	return context.WithValue(ctx, authIdentityKey{}, cp)
}

// IdentityFromContext extracts the authenticated caller identity, if any.
func IdentityFromContext(ctx context.Context) (AuthIdentity, bool) {
	id, ok := ctx.Value(authIdentityKey{}).(AuthIdentity)
	return id, ok
}

// TokenEntry represents one configured bearer token with RBAC roles and lifecycle state.
type TokenEntry struct {
	ID        string
	Token     string
	Roles     []Role
	ExpiresAt time.Time
	Revoked   bool
}

// HasRole reports whether the token grants role.
func (e TokenEntry) HasRole(role Role) bool {
	for _, r := range e.Roles {
		if r == role {
			return true
		}
	}
	return false
}

type tokenYAMLSpec struct {
	Tokens []tokenYAMLItem `yaml:"tokens"`
}

type tokenYAMLItem struct {
	ID        string   `yaml:"id"`
	Token     string   `yaml:"token"`
	Role      string   `yaml:"role"`
	Roles     []string `yaml:"roles"`
	ExpiresAt string   `yaml:"expires_at"`
	Revoked   bool     `yaml:"revoked"`
}

// DefaultMethodRole returns the required Role for a RaftKV gRPC method.
// Unknown RaftKV RPCs fail closed when RBAC enforcement is enabled.
func DefaultMethodRole(fullMethod string) (Role, bool) {
	switch fullMethod {
	case "/raftkv.v1.KVService/Get",
		"/raftkv.v1.KVService/Scan",
		"/raftkv.v1.KVService/ScanPrefix":
		return RoleRead, true
	case "/raftkv.v1.KVService/Put",
		"/raftkv.v1.KVService/Delete",
		"/raftkv.v1.KVService/CompareAndSwap",
		"/raftkv.v1.KVService/Txn":
		return RoleWrite, true
	case "/raftkv.v1.AdminService/Status",
		"/raftkv.v1.AdminService/AddNode",
		"/raftkv.v1.AdminService/RemoveNode",
		"/raftkv.v1.AdminService/TransferLeadership",
		"/raftkv.v1.AdminService/TriggerSnapshot",
		"/raftkv.v1.AdminService/Backup":
		return RoleAdmin, true
	default:
		return "", false
	}
}

// ParseTokenFile parses either legacy newline-delimited bearer tokens (granted full
// read/write/admin roles for backwards compatibility) or structured YAML tokens with
// per-token roles, expiration timestamps, and revocation flags.
func ParseTokenFile(path string) ([]TokenEntry, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("security: token file path is empty")
	}
	raw, err := os.ReadFile(filepath.Clean(path)) //nolint:gosec // operator-configured auth.token_file path
	if err != nil {
		return nil, fmt.Errorf("security: read token file: %w", err)
	}
	return ParseTokenBytes(raw)
}

// ParseTokenBytes parses token configuration bytes in either structured YAML or legacy line format.
func ParseTokenBytes(raw []byte) ([]TokenEntry, error) {
	text := string(raw)
	if isYAMLTokenConfig(text) {
		var spec tokenYAMLSpec
		if err := yaml.Unmarshal(raw, &spec); err != nil {
			return nil, fmt.Errorf("%w: decode yaml: %w", ErrInvalidTokenFile, err)
		}
		if len(spec.Tokens) == 0 {
			return nil, ErrNoTokens
		}
		entries := make([]TokenEntry, 0, len(spec.Tokens))
		seenIDs := make(map[string]struct{}, len(spec.Tokens))
		for i, item := range spec.Tokens {
			tok := strings.TrimSpace(item.Token)
			if tok == "" {
				return nil, fmt.Errorf("%w: token entry %d has empty token", ErrInvalidTokenFile, i)
			}
			roles, err := normalizeRoles(item.Role, item.Roles)
			if err != nil {
				return nil, fmt.Errorf("%w: token entry %d: %w", ErrInvalidTokenFile, i, err)
			}
			var expires time.Time
			if strings.TrimSpace(item.ExpiresAt) != "" {
				parsed, perr := time.Parse(time.RFC3339, strings.TrimSpace(item.ExpiresAt))
				if perr != nil {
					return nil, fmt.Errorf("%w: token entry %d invalid expires_at %q: %w", ErrInvalidTokenFile, i, item.ExpiresAt, perr)
				}
				expires = parsed.UTC()
			}
			id := strings.TrimSpace(item.ID)
			if id == "" {
				id = tokenFingerprint(tok)
			}
			if _, dup := seenIDs[id]; dup {
				return nil, fmt.Errorf("%w: duplicate token id %q", ErrInvalidTokenFile, id)
			}
			seenIDs[id] = struct{}{}
			entries = append(entries, TokenEntry{
				ID:        id,
				Token:     tok,
				Roles:     roles,
				ExpiresAt: expires,
				Revoked:   item.Revoked,
			})
		}
		return entries, nil
	}

	var entries []TokenEntry
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		entries = append(entries, TokenEntry{
			ID:    tokenFingerprint(line),
			Token: line,
			Roles: []Role{RoleRead, RoleWrite, RoleAdmin},
		})
	}
	if len(entries) == 0 {
		return nil, ErrNoTokens
	}
	return entries, nil
}

func isYAMLTokenConfig(text string) bool {
	for _, line := range strings.Split(text, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		return trimmed == "tokens:" || strings.HasPrefix(trimmed, "tokens:")
	}
	return false
}

func normalizeRoles(single string, list []string) ([]Role, error) {
	seen := make(map[Role]struct{}, 3)
	addRole := func(raw string) error {
		r := Role(strings.ToLower(strings.TrimSpace(raw)))
		switch r {
		case RoleRead, RoleWrite, RoleAdmin:
			seen[r] = struct{}{}
			return nil
		default:
			return fmt.Errorf("unknown role %q (want read|write|admin)", raw)
		}
	}
	if strings.TrimSpace(single) != "" {
		if err := addRole(single); err != nil {
			return nil, err
		}
	}
	for _, item := range list {
		if strings.TrimSpace(item) == "" {
			continue
		}
		if err := addRole(item); err != nil {
			return nil, err
		}
	}
	if len(seen) == 0 {
		return nil, errors.New("at least one role (read|write|admin) is required")
	}
	ordered := make([]Role, 0, len(seen))
	for _, candidate := range []Role{RoleRead, RoleWrite, RoleAdmin} {
		if _, ok := seen[candidate]; ok {
			ordered = append(ordered, candidate)
		}
	}
	return ordered, nil
}

func tokenFingerprint(token string) string {
	sum := sha256.Sum256([]byte(token))
	return "tok-" + hex.EncodeToString(sum[:6])
}

type tokenSnapshot struct {
	entries    []TokenEntry
	modTime    time.Time
	size       int64
	loadedAt   time.Time
	revokedIDs map[string]bool
}

// TokenStore provides live-reloadable, constant-time bearer token authentication,
// token expiry, revocation, and RBAC authorization without cluster restarts.
type TokenStore struct {
	path   string
	logger *slog.Logger
	nowFn  func() time.Time
	snap   atomic.Pointer[tokenSnapshot]
	mu     sync.Mutex // serializes Reload / Revoke writes
}

// NewTokenStore loads token entries from path and returns an atomic live-reloadable store.
func NewTokenStore(path string, logger *slog.Logger, nowFn func() time.Time) (*TokenStore, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	s := &TokenStore{
		path:   filepath.Clean(path),
		logger: logger,
		nowFn:  nowFn,
	}
	if err := s.Reload(); err != nil {
		return nil, err
	}
	return s, nil
}

// NewStaticTokenStore builds a TokenStore initialized directly from entries for tests.
func NewStaticTokenStore(entries []TokenEntry, logger *slog.Logger, nowFn func() time.Time) (*TokenStore, error) {
	if len(entries) == 0 {
		return nil, ErrNoTokens
	}
	if logger == nil {
		logger = slog.Default()
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	cp := make([]TokenEntry, len(entries))
	for i, e := range entries {
		cp[i] = TokenEntry{
			ID:        e.ID,
			Token:     e.Token,
			Roles:     append([]Role(nil), e.Roles...),
			ExpiresAt: e.ExpiresAt,
			Revoked:   e.Revoked,
		}
		if cp[i].ID == "" {
			cp[i].ID = tokenFingerprint(cp[i].Token)
		}
		if len(cp[i].Roles) == 0 {
			cp[i].Roles = []Role{RoleRead, RoleWrite, RoleAdmin}
		}
	}
	s := &TokenStore{
		logger: logger,
		nowFn:  nowFn,
	}
	s.snap.Store(&tokenSnapshot{
		entries:    cp,
		loadedAt:   nowFn(),
		revokedIDs: make(map[string]bool),
	})
	return s, nil
}

// Reload re-reads the configured token file and atomically swaps active credentials.
// On parse/read error the previous active token snapshot stays intact.
func (s *TokenStore) Reload() error {
	if s.path == "" {
		return errors.New("security: static token store cannot reload from disk")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	info, err := os.Stat(s.path)
	if err != nil {
		return fmt.Errorf("security: stat token file: %w", err)
	}
	entries, err := ParseTokenFile(s.path)
	if err != nil {
		return err
	}

	prevRevoked := make(map[string]bool)
	if old := s.snap.Load(); old != nil {
		for k, v := range old.revokedIDs {
			prevRevoked[k] = v
		}
	}
	revokedCount := 0
	for i := range entries {
		if entries[i].Revoked || prevRevoked[entries[i].ID] {
			entries[i].Revoked = true
			revokedCount++
		}
	}

	s.snap.Store(&tokenSnapshot{
		entries:    entries,
		modTime:    info.ModTime(),
		size:       info.Size(),
		loadedAt:   s.nowFn(),
		revokedIDs: prevRevoked,
	})
	s.logger.Info("security token store reloaded",
		"audit", true,
		"token_count", len(entries),
		"revoked_count", revokedCount,
	)
	return nil
}

// Revoke marks tokenID revoked in memory immediately until removed/rotated out.
func (s *TokenStore) Revoke(tokenID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	old := s.snap.Load()
	if old == nil {
		return false
	}
	found := false
	nextEntries := make([]TokenEntry, len(old.entries))
	for i, e := range old.entries {
		nextEntries[i] = e
		nextEntries[i].Roles = append([]Role(nil), e.Roles...)
		if e.ID == tokenID {
			nextEntries[i].Revoked = true
			found = true
		}
	}
	if !found {
		return false
	}
	revoked := make(map[string]bool, len(old.revokedIDs)+1)
	for k, v := range old.revokedIDs {
		revoked[k] = v
	}
	revoked[tokenID] = true
	s.snap.Store(&tokenSnapshot{
		entries:    nextEntries,
		modTime:    old.modTime,
		size:       old.size,
		loadedAt:   s.nowFn(),
		revokedIDs: revoked,
	})
	s.logger.Warn("security token revoked", "audit", true, "token_id", tokenID)
	return true
}

// Watch polls the token file on interval and reloads automatically whenever mtime or size changes.
// It returns when ctx is cancelled.
func (s *TokenStore) Watch(ctx context.Context, interval time.Duration) {
	if s.path == "" || interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			info, err := os.Stat(s.path)
			if err != nil {
				s.logger.Warn("security token watch stat failed", "err", err)
				continue
			}
			cur := s.snap.Load()
			if cur != nil && info.ModTime().Equal(cur.modTime) && info.Size() == cur.size {
				continue
			}
			if rerr := s.Reload(); rerr != nil {
				s.logger.Error("security token auto-reload failed; keeping previous tokens", "err", rerr)
			}
		}
	}
}

// AuthorizeContext validates gRPC Bearer token metadata and RBAC permission for fullMethod,
// returning a derived context containing sanitized AuthIdentity.
func (s *TokenStore) AuthorizeContext(ctx context.Context, fullMethod string) (context.Context, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ctx, status.Error(codes.Unauthenticated, "missing authorization metadata")
	}
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return ctx, status.Error(codes.Unauthenticated, "missing authorization token")
	}
	id, err := s.verifyTokenAndMethod(vals[0], fullMethod)
	if err != nil {
		return ctx, err
	}
	return WithAuthIdentity(ctx, id), nil
}

// AuthorizeHTTP validates an HTTP Authorization Bearer header against any of requiredRoles.
func (s *TokenStore) AuthorizeHTTP(r *http.Request, requiredRoles ...Role) (AuthIdentity, int, string) {
	id, code, msg := s.verifyHeader(r.Header.Get("Authorization"))
	if code != 0 {
		return AuthIdentity{}, code, msg
	}
	if len(requiredRoles) > 0 {
		allowed := false
		for _, reqRole := range requiredRoles {
			for _, granted := range id.Roles {
				if granted == reqRole {
					allowed = true
					break
				}
			}
			if allowed {
				break
			}
		}
		if !allowed {
			return id, http.StatusForbidden, "insufficient role permissions"
		}
	}
	return id, http.StatusOK, ""
}

func (s *TokenStore) verifyTokenAndMethod(authHeader, fullMethod string) (AuthIdentity, error) {
	token, hasBearer := extractBearer(authHeader)
	if !hasBearer || token == "" {
		return AuthIdentity{}, status.Error(codes.Unauthenticated, "invalid authorization scheme")
	}
	entry, ok := s.constantTimeLookup(token)
	if !ok {
		return AuthIdentity{}, status.Error(codes.Unauthenticated, "invalid bearer token")
	}
	if entry.Revoked {
		return AuthIdentity{}, status.Error(codes.Unauthenticated, "bearer token revoked")
	}
	now := s.nowFn()
	if !entry.ExpiresAt.IsZero() && !now.Before(entry.ExpiresAt) {
		return AuthIdentity{}, status.Error(codes.Unauthenticated, "bearer token expired")
	}
	if fullMethod != "" {
		reqRole, known := DefaultMethodRole(fullMethod)
		if !known {
			return AuthIdentity{}, status.Errorf(codes.PermissionDenied, "method %s is not authorized", fullMethod)
		}
		if !entry.HasRole(reqRole) {
			return AuthIdentity{}, status.Errorf(codes.PermissionDenied, "role %q required for %s", reqRole, fullMethod)
		}
	}
	return AuthIdentity{
		TokenID: entry.ID,
		Roles:   append([]Role(nil), entry.Roles...),
	}, nil
}

func (s *TokenStore) verifyHeader(authHeader string) (AuthIdentity, int, string) {
	token, hasBearer := extractBearer(authHeader)
	if !hasBearer || token == "" {
		return AuthIdentity{}, http.StatusUnauthorized, "missing or invalid bearer token"
	}
	entry, ok := s.constantTimeLookup(token)
	if !ok {
		return AuthIdentity{}, http.StatusUnauthorized, "invalid bearer token"
	}
	if entry.Revoked {
		return AuthIdentity{}, http.StatusUnauthorized, "bearer token revoked"
	}
	if !entry.ExpiresAt.IsZero() && !s.nowFn().Before(entry.ExpiresAt) {
		return AuthIdentity{}, http.StatusUnauthorized, "bearer token expired"
	}
	return AuthIdentity{
		TokenID: entry.ID,
		Roles:   append([]Role(nil), entry.Roles...),
	}, 0, ""
}

func (s *TokenStore) constantTimeLookup(token string) (TokenEntry, bool) {
	snap := s.snap.Load()
	if snap == nil || len(snap.entries) == 0 {
		return TokenEntry{}, false
	}
	candidate := []byte(token)
	matchedIdx := -1
	matched := 0
	for i, entry := range snap.entries {
		eq := subtle.ConstantTimeCompare(candidate, []byte(entry.Token))
		matched |= eq
		if eq == 1 && matchedIdx < 0 {
			matchedIdx = i
		}
	}
	if matched != 1 || matchedIdx < 0 {
		return TokenEntry{}, false
	}
	return snap.entries[matchedIdx], true
}
