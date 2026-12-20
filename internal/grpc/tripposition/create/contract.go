//go:generate mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package create

import (
	"context"

	"github.com/505Eclypsia/template/internal/model"
)

type useCase interface {
	Create(ctx context.Context, tripPosition *model.TripPosition) (*model.TripPosition, error)
}
