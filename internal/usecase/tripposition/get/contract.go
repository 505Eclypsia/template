package get

import (
	"context"

	"github.com/google/uuid"

	"github.com/505Eclypsia/template/internal/model"
)

type tripRepository interface {
	GetTripByID(ctx context.Context, id uuid.UUID) (*model.Trip, error)
	ListTripPositions(ctx context.Context, tripID uuid.UUID, filter model.TripPositionFilter) ([]model.TripPosition, error)
}
