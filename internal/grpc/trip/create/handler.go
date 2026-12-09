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

func (h *Handler) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	tripModel, err := validateAndConvert(req)
	if err != nil {
		return nil, dE.LogAndConvert(ctx, h.logger, "grpc create trip", err)
	}

	created, _, err := h.useCase.Create(ctx, &tripModel, nil)
	if err != nil {
		return nil, dE.LogAndConvert(ctx, h.logger, "grpc create trip", err)
	}

	return convert.TripToProto(created), nil
}

func validateAndConvert(req *tripv1.CreateTripRequest) (model.Trip, error) {
	if req == nil {
		return model.Trip{}, &domain.ValidationError{Field: "request", Message: errMsgRequired}
	}
	userID, err := uuid.Parse(req.GetUserId())
	if err != nil {
		return model.Trip{}, &domain.ValidationError{Field: "user_id", Message: errMsgInvalidUUID}
	}
	driverID, err := uuid.Parse(req.GetDriverId())
	if err != nil {
		return model.Trip{}, &domain.ValidationError{Field: "driver_id", Message: errMsgInvalidUUID}
	}
	if req.GetStartPoint() == nil {
		return model.Trip{}, &domain.ValidationError{Field: "start_point", Message: errMsgRequired}
	}
	if req.GetEndPoint() == nil {
		return model.Trip{}, &domain.ValidationError{Field: "end_point", Message: errMsgRequired}
	}

	return model.Trip{
		UserID:         userID,
		DriverID:       driverID,
		StartLatitude:  req.GetStartPoint().GetLatitude(),
		StartLongitude: req.GetStartPoint().GetLongitude(),
		EndLatitude:    req.GetEndPoint().GetLatitude(),
		EndLongitude:   req.GetEndPoint().GetLongitude(),
		Price:          req.GetPrice(),
	}, nil
}
