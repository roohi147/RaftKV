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
)

// ReadinessFunc reports whether the node is ready to serve client traffic.
type ReadinessFunc func() (ready bool, reason string)

// AdminServer serves HTTP operational endpoints (/healthz, /readyz, /metrics, /debug/pprof)
// on admin_addr.
type AdminServer struct {
	addr       string
	logger     *slog.Logger
	readyFn    ReadinessFunc
	metricsHdl http.Handler

	mu     sync.Mutex
	lis    net.Listener
	srv    *http.Server
	wg     sync.WaitGroup
	closed bool
}

// AdminOptions configures an AdminServer.
type AdminOptions struct {
	Addr           string
	Logger         *slog.Logger
	ReadyFn        ReadinessFunc
	MetricsHandler http.Handler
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
			if _, err := w.Write([]byte("# metrics wired in Phase 10\n")); err != nil {
				return
			}
		})
	}

	return &AdminServer{
		addr:       opts.Addr,
		logger:     opts.Logger,
		readyFn:    readyFn,
		metricsHdl: metricsHdl,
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
	mux.Handle("GET /metrics", a.metricsHdl)
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ConnState: func(c net.Conn, st http.ConnState) {
			a.logger.Info("conn_state_debug", "remote", c.RemoteAddr().String(), "state", st.String())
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
