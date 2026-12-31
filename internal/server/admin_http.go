package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"sync"
	"time"

	"github.com/roohi147/raftkv/internal/security"
)

// ReadinessFunc reports whether the node is ready to serve client traffic.
type ReadinessFunc func() (ready bool, reason string)

// AdminServer serves HTTP operational endpoints (/healthz, /readyz, /metrics,
// /debug/pprof, /admin/certs, /admin/reload) on admin_addr.
type AdminServer struct {
	addr         string
	logger       *slog.Logger
	readyFn      ReadinessFunc
	metricsHdl   http.Handler
	tokenStore   *security.TokenStore
	protectHTTP  bool
	certReloader *security.CertReloader
	auditLogger  *security.AuditLogger

	mu     sync.Mutex
	lis    net.Listener
	srv    *http.Server
	wg     sync.WaitGroup
	closed bool
}

// AdminOptions configures an AdminServer.
type AdminOptions struct {
	Addr             string
	Logger           *slog.Logger
	ReadyFn          ReadinessFunc
	MetricsHandler   http.Handler
	TokenStore       *security.TokenStore
	ProtectAdminHTTP bool
	CertReloader     *security.CertReloader
	AuditLogger      *security.AuditLogger
}

// NewAdminServer constructs an AdminServer. Call Start() to bind and serve.
func NewAdminServer(opts AdminOptions) (*AdminServer, error) {
	if opts.Addr == "" {
		return nil, errors.New("server: admin addr is required")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	readyFn := opts.ReadyFn
	if readyFn == nil {
		readyFn = func() (bool, string) { return true, "" }
	}
	metricsHdl := opts.MetricsHandler
	if metricsHdl == nil {
		metricsHdl = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			if _, err := w.Write([]byte("# metrics handler not configured\n")); err != nil {
				return
			}
		})
	}

	audit := opts.AuditLogger
	if audit == nil {
		audit = security.NewAuditLogger(opts.Logger)
	}
	return &AdminServer{
		addr:         opts.Addr,
		logger:       opts.Logger,
		readyFn:      readyFn,
		metricsHdl:   metricsHdl,
		tokenStore:   opts.TokenStore,
		protectHTTP:  opts.ProtectAdminHTTP,
		certReloader: opts.CertReloader,
		auditLogger:  audit,
	}, nil
}

// Start binds the TCP listener and starts serving HTTP admin endpoints.
func (a *AdminServer) Start() error {
	lis, err := net.Listen("tcp", a.addr)
	if err != nil {
		return fmt.Errorf("server: listen admin %s: %w", a.addr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.handleHealthz)
	mux.HandleFunc("GET /readyz", a.handleReadyz)
	mux.Handle("GET /metrics", a.wrapHTTPAuth(a.metricsHdl, a.protectHTTP, security.RoleRead, security.RoleAdmin))
	mux.Handle("GET /admin/certs", a.wrapHTTPAuth(http.HandlerFunc(a.handleCertStatus), a.protectHTTP, security.RoleAdmin))
	mux.Handle("POST /admin/reload", a.wrapHTTPAuth(http.HandlerFunc(a.handleSecurityReload), a.protectHTTP || a.tokenStore != nil, security.RoleAdmin))
	mux.Handle("/debug/pprof/", a.wrapHTTPAuth(http.HandlerFunc(pprof.Index), a.protectHTTP, security.RoleAdmin))
	mux.Handle("/debug/pprof/cmdline", a.wrapHTTPAuth(http.HandlerFunc(pprof.Cmdline), a.protectHTTP, security.RoleAdmin))
	mux.Handle("/debug/pprof/profile", a.wrapHTTPAuth(http.HandlerFunc(pprof.Profile), a.protectHTTP, security.RoleAdmin))
	mux.Handle("/debug/pprof/symbol", a.wrapHTTPAuth(http.HandlerFunc(pprof.Symbol), a.protectHTTP, security.RoleAdmin))
	mux.Handle("/debug/pprof/trace", a.wrapHTTPAuth(http.HandlerFunc(pprof.Trace), a.protectHTTP, security.RoleAdmin))

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
		ConnState: func(c net.Conn, st http.ConnState) {
			a.logger.Debug("conn_state_debug", "remote", c.RemoteAddr().String(), "state", st.String())
		},
	}

	a.mu.Lock()
	a.lis = lis
	a.srv = srv
	a.closed = false
	a.mu.Unlock()

	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		if err := srv.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			a.logger.Error("admin http server stopped unexpectedly", "err", err)
		}
	}()
	return nil
}

// Addr returns the bound listener address, or "" if not started.
func (a *AdminServer) Addr() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lis == nil {
		return ""
	}
	return a.lis.Addr().String()
}

// Shutdown gracefully stops the HTTP admin server within ctx's deadline.
func (a *AdminServer) Shutdown(ctx context.Context) error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.closed = true
	srv := a.srv
	a.mu.Unlock()

	var err error
	if srv != nil {
		err = srv.Shutdown(ctx)
	}
	a.wg.Wait()
	return err
}

func (a *AdminServer) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *AdminServer) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	ready, reason := a.readyFn()
	if !ready {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"status": "not_ready",
			"reason": reason,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func writeJSON(w http.ResponseWriter, statusCode int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		return
	}
}

func (a *AdminServer) wrapHTTPAuth(next http.Handler, requireAuth bool, roles ...security.Role) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		if !requireAuth {
			next.ServeHTTP(w, r)
			return
		}
		if a.tokenStore == nil {
			a.auditLogger.Log(security.AuditEvent{
				Action:     "http:" + r.URL.Path,
				RemoteAddr: r.RemoteAddr,
				Outcome:    "denied",
				Reason:     "token_store_not_configured",
			})
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "authentication required"})
			return
		}
		id, code, msg := a.tokenStore.AuthorizeHTTP(r, roles...)
		if code != http.StatusOK {
			a.auditLogger.Log(security.AuditEvent{
				Actor:      id.TokenID,
				Roles:      id.Roles,
				Action:     "http:" + r.URL.Path,
				RemoteAddr: r.RemoteAddr,
				Outcome:    "denied",
				Reason:     msg,
			})
			writeJSON(w, code, map[string]string{"error": msg})
			return
		}
		next.ServeHTTP(w, r.WithContext(security.WithAuthIdentity(r.Context(), id)))
	})
}

func (a *AdminServer) handleCertStatus(w http.ResponseWriter, _ *http.Request) {
	if a.certReloader == nil {
		writeJSON(w, http.StatusOK, map[string]any{"tls_enabled": false})
		return
	}
	st := a.certReloader.Status()
	writeJSON(w, http.StatusOK, map[string]any{
		"tls_enabled":    true,
		"leaf_subject":   st.LeafSubject,
		"leaf_serial":    st.LeafSerial,
		"leaf_not_after": st.LeafNotAfter,
		"leaf_remaining": st.LeafRemaining.Round(time.Second).String(),
		"ca_not_after":   st.CANotAfter,
		"ca_remaining":   st.CARemaining.Round(time.Second).String(),
		"warn":           st.Warn,
		"expired":        st.Expired,
		"loaded_at":      st.LoadedAt,
	})
}

func (a *AdminServer) handleSecurityReload(w http.ResponseWriter, r *http.Request) {
	id, _ := security.IdentityFromContext(r.Context())
	res := map[string]any{}
	if a.tokenStore != nil {
		if err := a.tokenStore.Reload(); err != nil {
			a.auditLogger.Log(security.AuditEvent{
				Actor:      id.TokenID,
				Roles:      id.Roles,
				Action:     "http:/admin/reload",
				RemoteAddr: r.RemoteAddr,
				Outcome:    "error",
				Reason:     err.Error(),
			})
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		res["tokens_reloaded"] = true
	}
	if a.certReloader != nil {
		changed, err := a.certReloader.Reload()
		if err != nil {
			a.auditLogger.Log(security.AuditEvent{
				Actor:      id.TokenID,
				Roles:      id.Roles,
				Action:     "http:/admin/reload",
				RemoteAddr: r.RemoteAddr,
				Outcome:    "error",
				Reason:     err.Error(),
			})
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		res["certs_reloaded"] = changed
	}
	a.auditLogger.Log(security.AuditEvent{
		Actor:      id.TokenID,
		Roles:      id.Roles,
		Action:     "http:/admin/reload",
		RemoteAddr: r.RemoteAddr,
		Outcome:    "allowed",
	})
	writeJSON(w, http.StatusOK, res)
}
