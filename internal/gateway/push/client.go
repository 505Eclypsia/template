package push

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pushv1 "github.com/505Eclypsia/template/internal/generated/push/v1"
)

const sendPushMethod = "/tripgo.push.v1.PushService/SendPush"

var (
	ErrUnavailable       = errors.New("push service unavailable")
	ErrDeadlineExceeded  = errors.New("push service deadline exceeded")
	ErrResourceExhausted = errors.New("push service resource exhausted")
)

type metricsRecorder interface {
	RecordRPCClientDuration(ctx context.Context, d time.Duration, method, grpcCode string)
}

type Client struct {
	conn           *grpc.ClientConn
	client         pushv1.PushServiceClient
	requestTimeout time.Duration
	logger         *slog.Logger
	metrics        metricsRecorder
}

func New(
	addr string,
	requestTimeout time.Duration,
	logger *slog.Logger,
	metrics metricsRecorder,
	opts ...grpc.DialOption,
) (*Client, error) {
	if addr == "" {
		return nil, errors.New("push grpc address must not be empty")
	}
	if requestTimeout <= 0 {
		return nil, errors.New("push request timeout must be positive")
	}
	if logger == nil {
		logger = slog.Default()
	}

	dialOpts := make([]grpc.DialOption, 0, 2+len(opts))
	dialOpts = append(dialOpts,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler(
			otelgrpc.WithMeterProvider(metricnoop.NewMeterProvider()),
		)),
	)
	dialOpts = append(dialOpts, opts...)

	conn, err := grpc.NewClient(addr, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("dial push grpc %q: %w", addr, err)
	}

	return &Client{
		conn:           conn,
		client:         pushv1.NewPushServiceClient(conn),
		requestTimeout: requestTimeout,
		logger:         logger,
		metrics:        metrics,
	}, nil
}

func (c *Client) Close() {
	if c.conn != nil {
		if err := c.conn.Close(); err != nil {
			c.logger.Warn("close push grpc connection", "error", err)
		}
	}
}

func (c *Client) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	callCtx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()

	span := trace.SpanFromContext(callCtx)
	span.SetAttributes(
		attribute.String("trip.id", tripID.String()),
		attribute.String("push.kind", pushv1.PushKind_PUSH_KIND_REQUEST_POSITION.String()),
	)

	start := time.Now()
	_, err := c.client.SendPush(callCtx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Title:       "Position requested",
		Body:        "Please send current trip position",
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	elapsed := time.Since(start)

	code := extractCode(err)
	if c.metrics != nil {
		c.metrics.RecordRPCClientDuration(ctx, elapsed, sendPushMethod, code.String())
	}

	if err == nil {
		return nil
	}

	span.SetAttributes(attribute.String("rpc.grpc.status_code", code.String()))
	span.RecordError(err)
	span.SetStatus(otelcodes.Error, err.Error())

	return c.classifyError(callCtx, tripID, code, err)
}

func (c *Client) classifyError(ctx context.Context, tripID uuid.UUID, code codes.Code, err error) error {
	switch code {
	case codes.Unavailable:
		c.logger.WarnContext(ctx, "push service unavailable",
			"trip_id", tripID,
			"grpc_code", code.String(),
			"error", err,
		)
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	case codes.DeadlineExceeded:
		c.logger.WarnContext(ctx, "push service deadline exceeded",
			"trip_id", tripID,
			"grpc_code", code.String(),
			"error", err,
		)
		return fmt.Errorf("%w: %w", ErrDeadlineExceeded, err)
	case codes.ResourceExhausted:
		c.logger.WarnContext(ctx, "push service rate limited",
			"trip_id", tripID,
			"grpc_code", code.String(),
			"error", err,
		)
		return fmt.Errorf("%w: %w", ErrResourceExhausted, err)
	default:
		c.logger.WarnContext(ctx, "push grpc request failed",
			"trip_id", tripID,
			"grpc_code", code.String(),
			"error", err,
		)
		return fmt.Errorf("push grpc (%s): %w", code.String(), err)
	}
}

func extractCode(err error) codes.Code {
	if err == nil {
		return codes.OK
	}
	if st, ok := status.FromError(err); ok {
		return st.Code()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return codes.DeadlineExceeded
	}
	if errors.Is(err, context.Canceled) {
		return codes.Canceled
	}
	return codes.Unknown
}
