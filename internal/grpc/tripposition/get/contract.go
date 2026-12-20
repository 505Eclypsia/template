//go:generate mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package get

import (
	"context"

	"github.com/google/uuid"

	"github.com/505Eclypsia/template/internal/model"
)

type useCase interface {
	ListTripPositions(ctx context.Context, tripID uuid.UUID, filter model.TripPositionFilter) ([]model.TripPosition, error)
}
