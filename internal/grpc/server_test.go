package grpc_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/505Eclypsia/template/internal/domain/trip"
	tripv1 "github.com/505Eclypsia/template/internal/generated/trip/v1"
	appGRPC "github.com/505Eclypsia/template/internal/grpc"
	tripCreate "github.com/505Eclypsia/template/internal/grpc/trip/create"
	tripFinish "github.com/505Eclypsia/template/internal/grpc/trip/finish"
	tripGet "github.com/505Eclypsia/template/internal/grpc/trip/get"
	tripPosCreate "github.com/505Eclypsia/template/internal/grpc/tripposition/create"
	tripPosGet "github.com/505Eclypsia/template/internal/grpc/tripposition/get"
	"github.com/505Eclypsia/template/internal/model"
)

type stubCreateUC struct {
	fn func(context.Context, *model.Trip, *uuid.UUID) (*model.Trip, bool, error)
}

func (s *stubCreateUC) Create(ctx context.Context, trip *model.Trip, key *uuid.UUID) (*model.Trip, bool, error) {
	return s.fn(ctx, trip, key)
}

type stubGetUC struct {
	fn func(context.Context, uuid.UUID) (*model.Trip, error)
}

func (s *stubGetUC) Get(ctx context.Context, id uuid.UUID) (*model.Trip, error) {
	return s.fn(ctx, id)
}

type stubFinishUC struct {
	fn func(context.Context, uuid.UUID, time.Time) (*model.Trip, error)
}

func (s *stubFinishUC) Finish(ctx context.Context, id uuid.UUID, at time.Time) (*model.Trip, error) {
	return s.fn(ctx, id, at)
}

type stubPosCreateUC struct {
	fn func(context.Context, *model.TripPosition) (*model.TripPosition, error)
}

func (s *stubPosCreateUC) Create(ctx context.Context, p *model.TripPosition) (*model.TripPosition, error) {
	return s.fn(ctx, p)
}

type stubPosGetUC struct {
	fn func(context.Context, uuid.UUID, model.TripPositionFilter) ([]model.TripPosition, error)
}

func (s *stubPosGetUC) ListTripPositions(
	ctx context.Context,
	tripID uuid.UUID,
	filter model.TripPositionFilter,
) ([]model.TripPosition, error) {
	return s.fn(ctx, tripID, filter)
}

type serverDeps struct {
	createUC    *stubCreateUC
	getUC       *stubGetUC
	finishUC    *stubFinishUC
	createPosUC *stubPosCreateUC
	listPosUC   *stubPosGetUC
}

func startTestGRPC(t *testing.T, deps serverDeps) (tripv1.TripServiceClient, healthpb.HealthClient) {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := appGRPC.NewServer(
		tripCreate.New(deps.createUC, logger),
		tripGet.New(deps.getUC, logger),
		tripFinish.New(deps.finishUC, logger),
		tripPosCreate.New(deps.createPosUC, logger),
		tripPosGet.New(deps.listPosUC, logger),
		logger,
		nil,
	)

	lis := bufconn.Listen(1 << 20)
	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return tripv1.NewTripServiceClient(conn), healthpb.NewHealthClient(conn)
}

func TestTripService_Health(t *testing.T) {
	_, hc := startTestGRPC(t, serverDeps{})

	resp, err := hc.Check(context.Background(), &healthpb.HealthCheckRequest{})
	require.NoError(t, err)
	assert.Equal(t, healthpb.HealthCheckResponse_SERVING, resp.GetStatus())
}

func TestTripService_CreateTrip(t *testing.T) {
	userID := uuid.New()
	driverID := uuid.New()
	tripID := uuid.New()
	startedAt := time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)

	t.Run("success", func(t *testing.T) {
		client, _ := startTestGRPC(t, serverDeps{
			createUC: &stubCreateUC{
				fn: func(_ context.Context, tr *model.Trip, key *uuid.UUID) (*model.Trip, bool, error) {
					assert.Nil(t, key)
					assert.Equal(t, userID, tr.UserID)
					assert.Equal(t, driverID, tr.DriverID)
					tr.ID = tripID
					tr.Status = domain.StatusActive
					tr.StartedAt = startedAt
					return tr, true, nil
				},
			},
		})

		got, err := client.CreateTrip(context.Background(), &tripv1.CreateTripRequest{
			UserId:     userID.String(),
			DriverId:   driverID.String(),
			StartPoint: &tripv1.Coordinates{Latitude: 59.93, Longitude: 30.31},
			EndPoint:   &tripv1.Coordinates{Latitude: 59.92, Longitude: 30.36},
			Price:      1450,
		})
		require.NoError(t, err)
		assert.Equal(t, tripID.String(), got.GetId())
		assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, got.GetStatus())
		assert.Equal(t, int64(1450), got.GetPrice())
	})

	t.Run("validation and error codes", func(t *testing.T) {
		tests := []struct {
			name     string
			req      *tripv1.CreateTripRequest
			ucErr    error
			wantCode codes.Code
		}{
			{
				name:     "invalid user id",
				req:      &tripv1.CreateTripRequest{UserId: "bad", DriverId: driverID.String()},
				wantCode: codes.InvalidArgument,
			},
			{
				name:     "missing start point",
				req:      &tripv1.CreateTripRequest{UserId: userID.String(), DriverId: driverID.String()},
				wantCode: codes.InvalidArgument,
			},
			{
				name: "driver busy",
				req: &tripv1.CreateTripRequest{
					UserId:     userID.String(),
					DriverId:   driverID.String(),
					StartPoint: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3},
					EndPoint:   &tripv1.Coordinates{Latitude: 59.8, Longitude: 30.4},
				},
				ucErr:    domain.ErrDriverBusy,
				wantCode: codes.AlreadyExists,
			},
			{
				name: "internal error",
				req: &tripv1.CreateTripRequest{
					UserId:     userID.String(),
					DriverId:   driverID.String(),
					StartPoint: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3},
					EndPoint:   &tripv1.Coordinates{Latitude: 59.8, Longitude: 30.4},
				},
				ucErr:    errors.New("db down"),
				wantCode: codes.Internal,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				client, _ := startTestGRPC(t, serverDeps{
					createUC: &stubCreateUC{
						fn: func(context.Context, *model.Trip, *uuid.UUID) (*model.Trip, bool, error) {
							return nil, false, tt.ucErr
						},
					},
				})
				_, err := client.CreateTrip(context.Background(), tt.req)
				require.Error(t, err)
				assert.Equal(t, tt.wantCode, status.Code(err))
			})
		}
	})
}

func TestTripService_GetTrip(t *testing.T) {
	tripID := uuid.New()

	client, _ := startTestGRPC(t, serverDeps{
		getUC: &stubGetUC{
			fn: func(_ context.Context, id uuid.UUID) (*model.Trip, error) {
				if id == tripID {
					return &model.Trip{ID: tripID, UserID: uuid.New(), DriverID: uuid.New(), Status: domain.StatusActive}, nil
				}
				return nil, domain.ErrTripNotFound
			},
		},
	})

	got, err := client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: tripID.String()})
	require.NoError(t, err)
	assert.Equal(t, tripID.String(), got.GetId())

	_, err = client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: "not-a-uuid"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: uuid.NewString()})
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestTripService_FinishTrip(t *testing.T) {
	tripID := uuid.New()

	t.Run("success", func(t *testing.T) {
		client, _ := startTestGRPC(t, serverDeps{
			finishUC: &stubFinishUC{
				fn: func(_ context.Context, id uuid.UUID, at time.Time) (*model.Trip, error) {
					return &model.Trip{
						ID:         id,
						UserID:     uuid.New(),
						DriverID:   uuid.New(),
						Status:     domain.StatusCompleted,
						FinishedAt: &at,
					}, nil
				},
			},
		})
		got, err := client.FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: tripID.String()})
		require.NoError(t, err)
		assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_COMPLETED, got.GetStatus())
		assert.NotNil(t, got.GetFinishedAt())
	})

	t.Run("already completed", func(t *testing.T) {
		client, _ := startTestGRPC(t, serverDeps{
			finishUC: &stubFinishUC{
				fn: func(context.Context, uuid.UUID, time.Time) (*model.Trip, error) {
					return nil, domain.ErrTripCompleted
				},
			},
		})
		_, err := client.FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: tripID.String()})
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	})

	t.Run("invalid uuid", func(t *testing.T) {
		client, _ := startTestGRPC(t, serverDeps{})
		_, err := client.FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: "bad"})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})
}

func TestTripService_AddAndListPositions(t *testing.T) {
	tripID := uuid.New()
	now := time.Date(2026, 9, 1, 10, 5, 0, 0, time.UTC)

	client, _ := startTestGRPC(t, serverDeps{
		createPosUC: &stubPosCreateUC{
			fn: func(_ context.Context, p *model.TripPosition) (*model.TripPosition, error) {
				if p.TripID != tripID {
					return nil, domain.ErrTripCompleted
				}
				out := *p
				out.ID = 7
				return &out, nil
			},
		},
		listPosUC: &stubPosGetUC{
			fn: func(_ context.Context, id uuid.UUID, _ model.TripPositionFilter) ([]model.TripPosition, error) {
				if id != tripID {
					return nil, domain.ErrTripNotFound
				}
				return []model.TripPosition{{ID: 7, TripID: tripID, Latitude: 59.9, Longitude: 30.3, RecordedAt: now}}, nil
			},
		},
	})

	pos, err := client.AddPosition(context.Background(), &tripv1.AddPositionRequest{
		TripId:      tripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3},
		RecordedAt:  timestamppb.New(now),
	})
	require.NoError(t, err)
	assert.Equal(t, int64(7), pos.GetId())

	_, err = client.AddPosition(context.Background(), &tripv1.AddPositionRequest{TripId: tripID.String()})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = client.AddPosition(context.Background(), &tripv1.AddPositionRequest{
		TripId:      uuid.NewString(),
		Coordinates: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3},
		RecordedAt:  timestamppb.New(now),
	})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))

	listResp, err := client.ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: tripID.String()})
	require.NoError(t, err)
	require.Len(t, listResp.GetPositions(), 1)
	assert.Equal(t, int64(7), listResp.GetPositions()[0].GetId())

	_, err = client.ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: uuid.NewString()})
	assert.Equal(t, codes.NotFound, status.Code(err))

	_, err = client.ListPositions(context.Background(), &tripv1.ListPositionsRequest{
		TripId: tripID.String(),
		From:   timestamppb.New(now.Add(time.Minute)),
		To:     timestamppb.New(now),
	})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}
