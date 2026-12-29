package get

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/505Eclypsia/template/internal/domain/trip"
	"github.com/505Eclypsia/template/internal/model"
)

type UseCase struct {
	repo tripRepository
}

func New(repo tripRepository) *UseCase {
	return &UseCase{repo: repo}
}

func (uc *UseCase) GetTripPositions(ctx context.Context, tripID uuid.UUID) ([]model.TripPosition, error) {
	return uc.ListTripPositions(ctx, tripID, model.TripPositionFilter{})
}

func (uc *UseCase) ListTripPositions(
	ctx context.Context,
	tripID uuid.UUID,
	filter model.TripPositionFilter,
) ([]model.TripPosition, error) {
	if filter.From != nil && filter.To != nil && filter.From.After(*filter.To) {
		return nil, &domain.ValidationError{
			Field:   "from",
			Message: "must not be after to",
		}
	}
	if filter.Limit < 0 {
		return nil, &domain.ValidationError{
			Field:   "limit",
			Message: "must not be negative",
		}
	}

	if _, err := uc.repo.GetTripByID(ctx, tripID); err != nil {
		return nil, err
	}
	return uc.repo.ListTripPositions(ctx, tripID, filter)
}
