package get

import (
	"context"
	"log/slog"

	"github.com/google/uuid"

	domain "github.com/505Eclypsia/template/internal/domain/trip"
	tripv1 "github.com/505Eclypsia/template/internal/generated/trip/v1"
	dE "github.com/505Eclypsia/template/internal/grpc/domainerror"
	"github.com/505Eclypsia/template/internal/grpc/trip/convert"
)

type Handler struct {
	useCase useCase
	logger  *slog.Logger
}

func New(useCase useCase, logger *slog.Logger) *Handler {
	return &Handler{useCase: useCase, logger: logger}
}

func (h *Handler) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	tripID, err := uuid.Parse(req.GetTripId())
	if err != nil {
		return nil, dE.LogAndConvert(ctx, h.logger, "grpc list positions", &domain.ValidationError{
			Field:   "trip_id",
			Message: "must be a valid uuid",
		})
	}

	positions, err := h.useCase.GetTripPositions(ctx, tripID)
	if err != nil {
		return nil, dE.LogAndConvert(ctx, h.logger, "grpc list positions", err)
	}

	return &tripv1.ListPositionsResponse{
		Positions: convert.PositionsToProto(positions),
	}, nil
}
