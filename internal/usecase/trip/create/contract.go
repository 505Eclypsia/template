//go:generate mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package create

import (
	"context"

	"github.com/google/uuid"

	"github.com/505Eclypsia/template/internal/model"
)

type (
	tripRepository interface {
		Create(ctx context.Context, trip model.Trip) error
		AddTripStatusHistory(ctx context.Context, history model.TripStatusHistory) error
		GetIdempotencyKeyByID(ctx context.Context, id uuid.UUID) (*model.TripIdempotencyKey, error)
		AddTripIdempotencyKey(ctx context.Context, tIK model.TripIdempotencyKey) error
		GetTripByID(ctx context.Context, id uuid.UUID) (*model.Trip, error)
		LockIdempotencyKey(ctx context.Context, id uuid.UUID) error
		LockCommand(ctx context.Context, commandID uuid.UUID) error
		HasProcessedCommand(ctx context.Context, commandID uuid.UUID) (bool, error)
		TryMarkCommandProcessed(ctx context.Context, commandID, tripID uuid.UUID) (bool, error)
	}

	txManager interface {
		Do(ctx context.Context, fn func(ctx context.Context) error) error
	}

	metrics interface {
		IncTripsCreated(ctx context.Context)
	}
)
