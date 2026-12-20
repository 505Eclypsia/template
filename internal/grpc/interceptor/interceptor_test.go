package interceptor_test

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	tripv1 "github.com/505Eclypsia/template/internal/generated/trip/v1"
	"github.com/505Eclypsia/template/internal/grpc/interceptor"
)

type fakeMetrics struct {
	mu     sync.Mutex
	method string
	code   string
	calls  int
}

func (m *fakeMetrics) RecordRPCServerDuration(_ context.Context, _ time.Duration, method, grpcCode string) {
	m.mu.Lock()
	m.method = method
	m.code = grpcCode
	m.calls++
	m.mu.Unlock()
}

type panicTripServer struct {
	tripv1.UnimplementedTripServiceServer
	fn func(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error)
}

func (s *panicTripServer) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.fn(ctx, req)
}

func startTestServer(t *testing.T, fn func(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error)) (tripv1.TripServiceClient, *fakeMetrics, *bytes.Buffer) {
	t.Helper()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	m := &fakeMetrics{}

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(interceptor.Chain(logger, m))
	tripv1.RegisterTripServiceServer(srv, &panicTripServer{fn: fn})

	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(srv.GracefulStop)

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return tripv1.NewTripServiceClient(conn), m, &logBuf
}

func TestChain_RecordsMetricsAndLogs(t *testing.T) {
	client, m, logBuf := startTestServer(t, func(_ context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
		return &tripv1.Trip{Id: req.GetTripId()}, nil
	})

	resp, err := client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: "abc"})
	require.NoError(t, err)
	assert.Equal(t, "abc", resp.GetId())

	m.mu.Lock()
	assert.Equal(t, 1, m.calls)
	assert.Equal(t, "/tripgo.trip.v1.TripService/GetTrip", m.method)
	assert.Equal(t, codes.OK.String(), m.code)
	m.mu.Unlock()

	assert.Contains(t, logBuf.String(), "grpc request handled")
	assert.Contains(t, logBuf.String(), "/tripgo.trip.v1.TripService/GetTrip")
}

func TestChain_RecoverConvertsPanicToInternal(t *testing.T) {
	client, m, logBuf := startTestServer(t, func(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error) {
		panic("boom")
	})

	_, err := client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: "abc"})
	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err))

	m.mu.Lock()
	assert.Equal(t, 1, m.calls)
	assert.Equal(t, codes.Internal.String(), m.code)
	m.mu.Unlock()

	assert.Contains(t, logBuf.String(), "grpc panic recovered")
	assert.Contains(t, logBuf.String(), "boom")
}
