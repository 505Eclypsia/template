//go:build integration

package trip_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/505Eclypsia/template/internal/domain/trip"
	"github.com/505Eclypsia/template/internal/infra/postgres/transaction"
	"github.com/505Eclypsia/template/internal/model"
	repoTrip "github.com/505Eclypsia/template/internal/repository/trip"
)

func openIntegrationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		//nolint:gosec // учебный локальный DSN для интеграционных тестов
		dsn = "postgres://tripgo:tripgo@localhost:24032/tripgo?sslmode=disable"
	}

	pool, err := pgxpool.New(context.Background(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func TestRepository_TryMarkCommandProcessed_Duplicate(t *testing.T) {
	ctx := context.Background()
	pool := openIntegrationPool(t)
	repo := repoTrip.NewTripRepo(pool, 3*time.Second)

	tripID := uuid.New()
	commandID := uuid.New()
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DELETE FROM trips WHERE id = $1", tripID)
	})

	err := repo.Create(ctx, model.Trip{
		ID:             tripID,
		UserID:         uuid.New(),
		DriverID:       uuid.New(),
		StartLatitude:  59.93,
		StartLongitude: 30.31,
		EndLatitude:    59.92,
		EndLongitude:   30.36,
		Price:          1000,
		Status:         trip.StatusActive,
		StartedAt:      time.Now().UTC(),
	})
	require.NoError(t, err)

	processed, err := repo.HasProcessedCommand(ctx, commandID)
	require.NoError(t, err)
	assert.False(t, processed)

	alreadyProcessed, err := repo.TryMarkCommandProcessed(ctx, commandID, tripID)
	require.NoError(t, err)
	assert.False(t, alreadyProcessed)

	alreadyProcessed, err = repo.TryMarkCommandProcessed(ctx, commandID, tripID)
	require.NoError(t, err)
	assert.True(t, alreadyProcessed)

	processed, err = repo.HasProcessedCommand(ctx, commandID)
	require.NoError(t, err)
	assert.True(t, processed)
}

func TestRepository_CommandRollback(t *testing.T) {
	ctx := context.Background()
	pool := openIntegrationPool(t)
	repo := repoTrip.NewTripRepo(pool, 3*time.Second)
	txManager := transaction.NewTxManager(pool)

	tripID := uuid.New()
	commandID := uuid.New()
	errSimulated := errors.New("rollback command")

	doErr := txManager.Do(ctx, func(txCtx context.Context) error {
		if err := repo.Create(txCtx, model.Trip{
			ID:             tripID,
			UserID:         uuid.New(),
			DriverID:       uuid.New(),
			StartLatitude:  59.93,
			StartLongitude: 30.31,
			EndLatitude:    59.92,
			EndLongitude:   30.36,
			Price:          1000,
			Status:         trip.StatusActive,
			StartedAt:      time.Now().UTC(),
		}); err != nil {
			return err
		}
		alreadyProcessed, err := repo.TryMarkCommandProcessed(txCtx, commandID, tripID)
		require.NoError(t, err)
		require.False(t, alreadyProcessed)
		return errSimulated
	})
	require.ErrorIs(t, doErr, errSimulated)

	processed, err := repo.HasProcessedCommand(ctx, commandID)
	require.NoError(t, err)
	assert.False(t, processed)

	_, err = repo.GetTripByID(ctx, tripID)
	require.ErrorIs(t, err, trip.ErrTripNotFound)
}
