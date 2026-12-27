package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/your-org/go-boilerplate/internal/metrics"
)

// RequestIDKey is the metadata key; same name as the HTTP X-Request-ID header.
const RequestIDKey = "x-request-id"

// interceptor does for gRPC what the gin middlewares do for HTTP: request id,
// metrics, access log and panic recovery. It also hides internal errors:
// handlers return a gRPC status for errors the client should see, and any
// other error is logged and sent as INTERNAL.
type interceptor struct {
	log *zap.Logger
}

func (i interceptor) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	id := requestID(ctx)
	_ = grpc.SetHeader(ctx, metadata.Pairs(RequestIDKey, id))

	var resp any
	err := i.observe(ctx, info.FullMethod, id, func() (err error) {
		resp, err = next(ctx, req)
		return err
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (i interceptor) stream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	id := requestID(ss.Context())
	_ = ss.SetHeader(metadata.Pairs(RequestIDKey, id))

	return i.observe(ss.Context(), info.FullMethod, id, func() error { return next(srv, ss) })
}

// observe runs call and returns the error to send to the client.
func (i interceptor) observe(ctx context.Context, method, id string, call func() error) error {
	metrics.GRPCRequestsInFlight.Inc()
	defer metrics.GRPCRequestsInFlight.Dec()

	start := time.Now()
	cause := i.recovered(id, call)
	elapsed := time.Since(start)

	err := toStatus(cause)
	code := status.Code(err)
	metrics.GRPCRequestsTotal.WithLabelValues(method, code.String()).Inc()
	metrics.GRPCRequestDuration.WithLabelValues(method).Observe(elapsed.Seconds())

	// Health probes and reflection are noise in the access log.
	if strings.HasPrefix(method, "/grpc.health.") || strings.HasPrefix(method, "/grpc.reflection.") {
		return err
	}

	fields := []zap.Field{
		zap.String("request_id", id),
		zap.String("method", method),
		zap.String("code", code.String()),
		zap.Float64("latency_ms", float64(elapsed.Microseconds())/1000),
	}
	if p, ok := peer.FromContext(ctx); ok {
		fields = append(fields, zap.String("client_addr", p.Addr.String()))
	}
	if cause != nil {
		fields = append(fields, zap.String("errors", cause.Error()))
	}

	switch code {
	case codes.OK:
		i.log.Info("request", fields...)
	case codes.Internal, codes.Unknown, codes.DataLoss, codes.Unavailable:
		i.log.Error("request", fields...)
	default:
		i.log.Warn("request", fields...)
	}
	return err
}

func (i interceptor) recovered(id string, call func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			i.log.Error("panic recovered", zap.Any("panic", p), zap.String("request_id", id), zap.Stack("stack"))
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	return call()
}

func toStatus(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Internal, "internal server error")
}

// requestID reuses the caller's x-request-id or generates a new one.
func requestID(ctx context.Context) string {
	if v := metadata.ValueFromIncomingContext(ctx, RequestIDKey); len(v) > 0 && v[0] != "" {
		return v[0]
	}
	return uuid.NewString()
}
