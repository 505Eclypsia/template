package domainerror

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/505Eclypsia/template/internal/domain/trip"
)

func ToStatus(err error) error {
	if err == nil {
		return nil
	}

	var valErr *domain.ValidationError

	switch {
	case errors.As(err, &valErr):
		return status.Error(codes.InvalidArgument, valErr.Error())
	case errors.Is(err, domain.ErrTripNotFound):
		return status.Error(codes.NotFound, "trip was not found")
	case errors.Is(err, domain.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "operation is not allowed for a completed trip")
	case errors.Is(err, domain.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "driver already has an active trip")
	case errors.Is(err, domain.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, "idempotency conflict")
	default:
		return status.Error(codes.Internal, "internal server error")
	}
}

func LogAndConvert(ctx context.Context, logger *slog.Logger, op string, err error) error {
	stErr := ToStatus(err)
	code := status.Code(stErr)

	if logger != nil {
		level := slog.LevelDebug
		if code == codes.Internal {
			level = slog.LevelError
		}
		logger.Log(ctx, level, op+" failed",
			slog.String("grpc_code", code.String()),
			slog.Any("error", err),
		)
	}

	return stErr
}
