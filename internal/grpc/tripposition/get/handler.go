package get

import (
	"context"
	"log/slog"

	"github.com/google/uuid"

	domain "github.com/505Eclypsia/template/internal/domain/trip"
	tripv1 "github.com/505Eclypsia/template/internal/generated/trip/v1"
	dE "github.com/505Eclypsia/template/internal/grpc/domainerror"
	"github.com/505Eclypsia/template/internal/grpc/trip/convert"
	"github.com/505Eclypsia/template/internal/model"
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

	filter, err := parseListPositionsFilter(req)
	if err != nil {
		return nil, dE.LogAndConvert(ctx, h.logger, "grpc list positions", err)
	}

	positions, err := h.useCase.ListTripPositions(ctx, tripID, filter)
	if err != nil {
		return nil, dE.LogAndConvert(ctx, h.logger, "grpc list positions", err)
	}

	return &tripv1.ListPositionsResponse{
		Positions: convert.PositionsToProto(positions),
	}, nil
}

func parseListPositionsFilter(req *tripv1.ListPositionsRequest) (model.TripPositionFilter, error) {
	var filter model.TripPositionFilter

	if ts := req.GetFrom(); ts != nil {
		if !ts.IsValid() {
			return model.TripPositionFilter{}, &domain.ValidationError{
				Field:   "from",
				Message: "must be a valid timestamp",
			}
		}
		t := ts.AsTime()
		filter.From = &t
	}

	if ts := req.GetTo(); ts != nil {
		if !ts.IsValid() {
			return model.TripPositionFilter{}, &domain.ValidationError{
				Field:   "to",
				Message: "must be a valid timestamp",
			}
		}
		t := ts.AsTime()
		filter.To = &t
	}

	if filter.From != nil && filter.To != nil && filter.From.After(*filter.To) {
		return model.TripPositionFilter{}, &domain.ValidationError{
			Field:   "from",
			Message: "must not be after to",
		}
	}

	if req.GetLimit() < 0 {
		return model.TripPositionFilter{}, &domain.ValidationError{
			Field:   "limit",
			Message: "must not be negative",
		}
	}
	filter.Limit = req.GetLimit()

	return filter, nil
}
