package grpc

import (
	"context"
	"log/slog"
	"net"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/505Eclypsia/template/internal/generated/trip/v1"
	"github.com/505Eclypsia/template/internal/grpc/interceptor"
	tripCreate "github.com/505Eclypsia/template/internal/grpc/trip/create"
	tripFinish "github.com/505Eclypsia/template/internal/grpc/trip/finish"
	tripGet "github.com/505Eclypsia/template/internal/grpc/trip/get"
	tripPosCreate "github.com/505Eclypsia/template/internal/grpc/tripposition/create"
	tripPosGet "github.com/505Eclypsia/template/internal/grpc/tripposition/get"
)

type metricsRecorder interface {
	RecordRPCServerDuration(ctx context.Context, d time.Duration, method, grpcCode string)
}

type tripServiceHandler struct {
	tripv1.UnimplementedTripServiceServer

	createH    *tripCreate.Handler
	getH       *tripGet.Handler
	finishH    *tripFinish.Handler
	createPosH *tripPosCreate.Handler
	listPosH   *tripPosGet.Handler
}

func (s *tripServiceHandler) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.createH.CreateTrip(ctx, req)
}

func (s *tripServiceHandler) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.getH.GetTrip(ctx, req)
}

func (s *tripServiceHandler) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.finishH.FinishTrip(ctx, req)
}

func (s *tripServiceHandler) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.createPosH.AddPosition(ctx, req)
}

func (s *tripServiceHandler) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.listPosH.ListPositions(ctx, req)
}

type Server struct {
	grpcServer *grpc.Server
	health     *health.Server
}

func NewServer(
	createH *tripCreate.Handler,
	getH *tripGet.Handler,
	finishH *tripFinish.Handler,
	createPosH *tripPosCreate.Handler,
	listPosH *tripPosGet.Handler,
	logger *slog.Logger,
	metrics metricsRecorder,
) *Server {
	srv := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler(
			otelgrpc.WithMeterProvider(metricnoop.NewMeterProvider()),
		)),
		interceptor.Chain(logger, metrics),
	)

	tripv1.RegisterTripServiceServer(srv, &tripServiceHandler{
		createH:    createH,
		getH:       getH,
		finishH:    finishH,
		createPosH: createPosH,
		listPosH:   listPosH,
	})

	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, healthSrv)

	reflection.Register(srv)

	return &Server{
		grpcServer: srv,
		health:     healthSrv,
	}
}

func (s *Server) Serve(lis net.Listener) error {
	return s.grpcServer.Serve(lis)
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.health.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	s.health.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_NOT_SERVING)

	done := make(chan struct{})
	go func() {
		s.grpcServer.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.grpcServer.Stop()
		<-done
		return ctx.Err()
	}
}
