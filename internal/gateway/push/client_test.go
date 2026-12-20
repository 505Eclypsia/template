package push_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/505Eclypsia/template/internal/gateway/push"
	pushv1 "github.com/505Eclypsia/template/internal/generated/push/v1"
)

type fakePushServer struct {
	pushv1.UnimplementedPushServiceServer
	fn func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (f *fakePushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return f.fn(ctx, req)
}

type fakeMetrics struct {
	mu      sync.Mutex
	methods []string
	codes   []string
}

func (m *fakeMetrics) RecordRPCClientDuration(_ context.Context, _ time.Duration, method, grpcCode string) {
	m.mu.Lock()
	m.methods = append(m.methods, method)
	m.codes = append(m.codes, grpcCode)
	m.mu.Unlock()
}

func startTestPushServer(t *testing.T, timeout time.Duration, metrics *fakeMetrics, fn func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)) *push.Client {
	t.Helper()

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pushv1.RegisterPushServiceServer(srv, &fakePushServer{fn: fn})

	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(srv.GracefulStop)

	client, err := push.New(
		"passthrough:///bufnet",
		timeout,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		metrics,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
	)
	require.NoError(t, err)
	t.Cleanup(client.Close)

	return client
}

func TestClient_RequestPosition_Success(t *testing.T) {
	driverID := uuid.New()
	tripID := uuid.New()

	var gotReq *pushv1.SendPushRequest
	m := &fakeMetrics{}

	client := startTestPushServer(t, time.Second, m, func(_ context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		gotReq = req
		return &pushv1.SendPushResponse{
			MessageId:  uuid.NewString(),
			AcceptedAt: timestamppb.Now(),
		}, nil
	})

	err := client.RequestPosition(context.Background(), driverID, tripID)
	require.NoError(t, err)

	require.NotNil(t, gotReq)
	assert.NotEmpty(t, gotReq.GetRequestId())
	assert.Equal(t, driverID.String(), gotReq.GetRecipientId())
	assert.Equal(t, pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, gotReq.GetKind())
	assert.Equal(t, tripID.String(), gotReq.GetData()["trip_id"])

	require.Equal(t, []string{"/tripgo.push.v1.PushService/SendPush"}, m.methods)
	require.Equal(t, []string{codes.OK.String()}, m.codes)
}

func TestClient_RequestPosition_DistinguishesCodes(t *testing.T) {
	tests := []struct {
		name     string
		grpcCode codes.Code
		wantErr  error
	}{
		{
			name:     "unavailable",
			grpcCode: codes.Unavailable,
			wantErr:  push.ErrUnavailable,
		},
		{
			name:     "resource exhausted",
			grpcCode: codes.ResourceExhausted,
			wantErr:  push.ErrResourceExhausted,
		},
		{
			name:     "deadline exceeded",
			grpcCode: codes.DeadlineExceeded,
			wantErr:  push.ErrDeadlineExceeded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &fakeMetrics{}
			client := startTestPushServer(t, time.Second, m, func(_ context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				return nil, status.Error(tt.grpcCode, "failed")
			})

			err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, []string{tt.grpcCode.String()}, m.codes)
		})
	}
}

func TestClient_RequestPosition_Timeout(t *testing.T) {
	m := &fakeMetrics{}
	client := startTestPushServer(t, 30*time.Millisecond, m, func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	})

	err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
	require.ErrorIs(t, err, push.ErrDeadlineExceeded)
	assert.Equal(t, []string{codes.DeadlineExceeded.String()}, m.codes)
}
