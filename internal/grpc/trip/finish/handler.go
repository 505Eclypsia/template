package finish

import (
	"context"
	"log/slog"
	"time"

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

func (h *Handler) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	tripID, err := uuid.Parse(req.GetTripId())
	if err != nil {
		return nil, dE.LogAndConvert(ctx, h.logger, "grpc finish trip", &domain.ValidationError{
			Field:   "trip_id",
			Message: "must be a valid uuid",
		})
	}

	tripModel, err := h.useCase.Finish(ctx, tripID, time.Now())
	if err != nil {
		return nil, dE.LogAndConvert(ctx, h.logger, "grpc finish trip", err)
	}

	return convert.TripToProto(tripModel), nil
}
