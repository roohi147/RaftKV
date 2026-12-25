package server

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AuthFunc validates an incoming RPC context and returns a gRPC Unauthenticated
// (or PermissionDenied) error when credentials are missing or invalid.
type AuthFunc func(ctx context.Context, fullMethod string) error

// MetricsRecorder records per-RPC completion metrics for gRPC client/admin APIs.
type MetricsRecorder func(method string, code codes.Code, d time.Duration)

// StateProvider supplies current node term and role labels for structured logs.
type StateProvider func() (term uint64, role string)

// InterceptorConfig configures gRPC server interceptors.
type InterceptorConfig struct {
	Logger        *slog.Logger
	StateFn       StateProvider
	AuthFn        AuthFunc
	MetricsFn     MetricsRecorder
	SkipAuthPaths map[string]bool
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

		if cfg.AuthFn != nil && !cfg.SkipAuthPaths[info.FullMethod] {
			if authErr := cfg.AuthFn(ctx, info.FullMethod); authErr != nil {
				return nil, authErr
			}
		}
		return handler(ctx, req)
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

		if cfg.AuthFn != nil && !cfg.SkipAuthPaths[info.FullMethod] {
			if authErr := cfg.AuthFn(ss.Context(), info.FullMethod); authErr != nil {
				return authErr
			}
		}
		wrapped := &wrappedStream{ServerStream: ss, ctx: context.WithValue(ss.Context(), requestIDKey{}, reqID)}
		return handler(srv, wrapped)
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
