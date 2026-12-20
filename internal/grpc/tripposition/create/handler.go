package create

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

const (
	errMsgRequired    = "is required"
	errMsgInvalidUUID = "must be a valid uuid"
)

type Handler struct {
	useCase useCase
	logger  *slog.Logger
}

func New(useCase useCase, logger *slog.Logger) *Handler {
	return &Handler{useCase: useCase, logger: logger}
}

func (h *Handler) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	posModel, err := validateAndConvert(req)
	if err != nil {
		return nil, dE.LogAndConvert(ctx, h.logger, "grpc add position", err)
	}

	created, err := h.useCase.Create(ctx, &posModel)
	if err != nil {
		return nil, dE.LogAndConvert(ctx, h.logger, "grpc add position", err)
	}

	return convert.PositionToProto(created), nil
}

func validateAndConvert(req *tripv1.AddPositionRequest) (model.TripPosition, error) {
	if req == nil {
		return model.TripPosition{}, &domain.ValidationError{Field: "request", Message: errMsgRequired}
	}
	tripID, err := uuid.Parse(req.GetTripId())
	if err != nil {
		return model.TripPosition{}, &domain.ValidationError{Field: "trip_id", Message: errMsgInvalidUUID}
	}
	if req.GetCoordinates() == nil {
		return model.TripPosition{}, &domain.ValidationError{Field: "coordinates", Message: errMsgRequired}
	}
	recordedAt := convert.ProtoToTime(req.GetRecordedAt())
	if recordedAt.IsZero() {
		return model.TripPosition{}, &domain.ValidationError{Field: "recorded_at", Message: errMsgRequired}
	}

	return model.TripPosition{
		TripID:     tripID,
		Latitude:   req.GetCoordinates().GetLatitude(),
		Longitude:  req.GetCoordinates().GetLongitude(),
		RecordedAt: recordedAt,
	}, nil
}
