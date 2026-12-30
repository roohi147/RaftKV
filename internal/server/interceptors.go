package server

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/roohi147/raftkv/internal/security"
)

// AuthFunc validates an incoming RPC context and returns a gRPC Unauthenticated
// (or PermissionDenied) error when credentials are missing or invalid.
type AuthFunc func(ctx context.Context, fullMethod string) error

// ContextAuthFunc validates an incoming RPC context and returns a derived context
// carrying sanitized caller identity (never raw secret material).
type ContextAuthFunc func(ctx context.Context, fullMethod string) (context.Context, error)

// MetricsRecorder records per-RPC completion metrics for gRPC client/admin APIs.
type MetricsRecorder func(method string, code codes.Code, d time.Duration)

// StateProvider supplies current node term and role labels for structured logs.
type StateProvider func() (term uint64, role string)

// InterceptorConfig configures gRPC server interceptors.
type InterceptorConfig struct {
	Logger             *slog.Logger
	StateFn            StateProvider
	AuthFn             AuthFunc
	ContextAuthFn      ContextAuthFunc
	RateLimiter        *security.RateLimiter
	ConcurrencyLimiter *security.ConcurrencyLimiter
	AuditLogger        *security.AuditLogger
	OnSecurityDenial   func(outcome string)
	MetricsFn          MetricsRecorder
	SkipAuthPaths      map[string]bool
}

type requestIDKey struct{}

// RequestIDFromContext returns the generated request ID attached by server
// interceptors, or an empty string if none is present.
func RequestIDFromContext(ctx context.Context) string {
	v, ok := ctx.Value(requestIDKey{}).(string)
	if !ok {
		return ""
	}
	return v
}

// BuildServerOptions builds gRPC ServerOption chains with panic recovery,
// request-ID logging, optional auth, and optional metrics.
func BuildServerOptions(cfg InterceptorConfig, extra ...grpc.ServerOption) []grpc.ServerOption {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	var seq atomic.Uint64

	unary := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		reqID := fmt.Sprintf("req-%08x", seq.Add(1))
		ctx = context.WithValue(ctx, requestIDKey{}, reqID)
		start := time.Now()

		defer func() {
			if rec := recover(); rec != nil {
				cfg.Logger.Error("grpc panic recovered",
					"request_id", reqID,
					"method", info.FullMethod,
					"panic", fmt.Sprint(rec),
					"stack", string(debug.Stack()),
				)
				err = status.Error(codes.Internal, "internal server error")
			}
			code := status.Code(err)
			dur := time.Since(start)
			if cfg.MetricsFn != nil {
				cfg.MetricsFn(info.FullMethod, code, dur)
			}
			logRPC(cfg, reqID, info.FullMethod, code, dur)
		}()

		if cfg.ConcurrencyLimiter != nil {
			if !cfg.ConcurrencyLimiter.TryAcquire() {
				if cfg.OnSecurityDenial != nil {
					cfg.OnSecurityDenial("concurrency_limited")
				}
				return nil, status.Error(codes.ResourceExhausted, "server max concurrent requests exceeded")
			}
			defer cfg.ConcurrencyLimiter.Release()
		}

		ctx, authErr := authenticateRPC(ctx, cfg, reqID, info.FullMethod)
		if authErr != nil {
			if cfg.OnSecurityDenial != nil {
				cfg.OnSecurityDenial("denied")
			}
			return nil, authErr
		}
		if cfg.RateLimiter != nil && !cfg.RateLimiter.Allow(rateLimitKey(ctx)) {
			if cfg.OnSecurityDenial != nil {
				cfg.OnSecurityDenial("rate_limited")
			}
			auditRPC(cfg.AuditLogger, ctx, reqID, info.FullMethod, "denied", "rate limit exceeded")
			return nil, status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		resp, err = handler(ctx, req)
		if isAdminMethod(info.FullMethod) {
			outcome := "allowed"
			reason := ""
			if err != nil {
				outcome = "error"
				reason = status.Code(err).String()
			}
			auditRPC(cfg.AuditLogger, ctx, reqID, info.FullMethod, outcome, reason)
		}
		return resp, err
	}

	stream := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		reqID := fmt.Sprintf("req-%08x", seq.Add(1))
		start := time.Now()

		defer func() {
			if rec := recover(); rec != nil {
				cfg.Logger.Error("grpc stream panic recovered",
					"request_id", reqID,
					"method", info.FullMethod,
					"panic", fmt.Sprint(rec),
					"stack", string(debug.Stack()),
				)
				err = status.Error(codes.Internal, "internal server error")
			}
			code := status.Code(err)
			dur := time.Since(start)
			if cfg.MetricsFn != nil {
				cfg.MetricsFn(info.FullMethod, code, dur)
			}
			logRPC(cfg, reqID, info.FullMethod, code, dur)
		}()

		if cfg.ConcurrencyLimiter != nil {
			if !cfg.ConcurrencyLimiter.TryAcquire() {
				if cfg.OnSecurityDenial != nil {
					cfg.OnSecurityDenial("concurrency_limited")
				}
				return status.Error(codes.ResourceExhausted, "server max concurrent requests exceeded")
			}
			defer cfg.ConcurrencyLimiter.Release()
		}

		authCtx := context.WithValue(ss.Context(), requestIDKey{}, reqID)
		authCtx, authErr := authenticateRPC(authCtx, cfg, reqID, info.FullMethod)
		if authErr != nil {
			if cfg.OnSecurityDenial != nil {
				cfg.OnSecurityDenial("denied")
			}
			return authErr
		}
		if cfg.RateLimiter != nil && !cfg.RateLimiter.Allow(rateLimitKey(authCtx)) {
			if cfg.OnSecurityDenial != nil {
				cfg.OnSecurityDenial("rate_limited")
			}
			auditRPC(cfg.AuditLogger, authCtx, reqID, info.FullMethod, "denied", "rate limit exceeded")
			return status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		wrapped := &wrappedStream{ServerStream: ss, ctx: authCtx}
		err = handler(srv, wrapped)
		if isAdminMethod(info.FullMethod) {
			outcome := "allowed"
			reason := ""
			if err != nil {
				outcome = "error"
				reason = status.Code(err).String()
			}
			auditRPC(cfg.AuditLogger, authCtx, reqID, info.FullMethod, outcome, reason)
		}
		return err
	}

	opts := make([]grpc.ServerOption, 0, 2+len(extra))
	opts = append(opts, extra...)
	opts = append(opts,
		grpc.ChainUnaryInterceptor(unary),
		grpc.ChainStreamInterceptor(stream),
	)
	return opts
}

type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedStream) Context() context.Context {
	return w.ctx
}

func logRPC(cfg InterceptorConfig, reqID, method string, code codes.Code, dur time.Duration) {
	var term uint64
	role := "unknown"
	if cfg.StateFn != nil {
		term, role = cfg.StateFn()
	}
	attrs := []any{
		"request_id", reqID,
		"method", method,
		"code", code.String(),
		"duration_ms", float64(dur.Microseconds()) / 1000.0,
		"term", term,
		"role", role,
	}
	if code == codes.Internal || code == codes.DataLoss {
		cfg.Logger.Error("grpc request failed", attrs...)
		return
	}
	cfg.Logger.Debug("grpc request completed", attrs...)
}

func authenticateRPC(ctx context.Context, cfg InterceptorConfig, reqID, fullMethod string) (context.Context, error) {
	if cfg.SkipAuthPaths[fullMethod] {
		return ctx, nil
	}
	var err error
	if cfg.ContextAuthFn != nil {
		ctx, err = cfg.ContextAuthFn(ctx, fullMethod)
	} else if cfg.AuthFn != nil {
		err = cfg.AuthFn(ctx, fullMethod)
	}
	if err != nil {
		auditRPC(cfg.AuditLogger, ctx, reqID, fullMethod, "denied", status.Code(err).String())
		return ctx, err
	}
	return ctx, nil
}

func rateLimitKey(ctx context.Context) string {
	if id, ok := security.IdentityFromContext(ctx); ok && id.TokenID != "" {
		return "tok:" + id.TokenID
	}
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return "peer:" + p.Addr.String()
	}
	return "anonymous"
}

func remoteAddrFromContext(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return p.Addr.String()
	}
	return ""
}

func isAdminMethod(fullMethod string) bool {
	return strings.HasPrefix(fullMethod, "/raftkv.v1.AdminService/")
}

func auditRPC(al *security.AuditLogger, ctx context.Context, reqID, method, outcome, reason string) {
	if al == nil {
		return
	}
	actor := "anonymous"
	var roles []security.Role
	if id, ok := security.IdentityFromContext(ctx); ok {
		actor = id.TokenID
		roles = id.Roles
	}
	al.Log(security.AuditEvent{
		Actor:      actor,
		Roles:      roles,
		Action:     method,
		RequestID:  reqID,
		RemoteAddr: remoteAddrFromContext(ctx),
		Outcome:    outcome,
		Reason:     reason,
	})
}
