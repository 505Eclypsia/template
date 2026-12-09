package interceptor

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type metricsRecorder interface {
	RecordRPCServerDuration(ctx context.Context, d time.Duration, method, grpcCode string)
}

func Chain(logger *slog.Logger, metrics metricsRecorder) grpc.ServerOption {
	if logger == nil {
		logger = slog.Default()
	}
	return grpc.ChainUnaryInterceptor(
		observe(logger, metrics),
		recoverer(logger),
	)
}

func observe(logger *slog.Logger, metrics metricsRecorder) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		duration := time.Since(start)

		code := status.Code(err)
		span := trace.SpanFromContext(ctx)
		span.SetAttributes(attribute.String("rpc.grpc.status_code", code.String()))
		if err != nil {
			span.RecordError(err)
			if code == codes.Internal || code == codes.Unknown {
				span.SetStatus(otelcodes.Error, err.Error())
			}
		}

		if metrics != nil {
			metrics.RecordRPCServerDuration(ctx, duration, info.FullMethod, code.String())
		}

		level := slog.LevelInfo
		if code == codes.Internal || code == codes.Unknown {
			level = slog.LevelError
		}
		logger.LogAttrs(ctx, level, "grpc request handled",
			slog.String("service", "trip-service"),
			slog.String("method", info.FullMethod),
			slog.String("grpc_code", code.String()),
			slog.Int64("duration_ms", duration.Milliseconds()),
		)

		return resp, err
	}
}

func recoverer(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp any, err error) {
		defer func() {
			rec := recover()
			if rec == nil {
				return
			}

			span := trace.SpanFromContext(ctx)
			span.RecordError(fmt.Errorf("panic: %v", rec))
			span.SetStatus(otelcodes.Error, "panic recovered")

			logger.ErrorContext(ctx, "grpc panic recovered",
				slog.String("service", "trip-service"),
				slog.String("method", info.FullMethod),
				slog.Any("panic", rec),
				slog.String("stack", string(debug.Stack())),
			)

			err = status.Error(codes.Internal, "internal server error")
		}()

		return handler(ctx, req)
	}
}
