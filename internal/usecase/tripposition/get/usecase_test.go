package get_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	domain "github.com/505Eclypsia/template/internal/domain/trip"
	"github.com/505Eclypsia/template/internal/model"
	"github.com/505Eclypsia/template/internal/usecase/tripposition/get"
)

type stubRepo struct {
	trip       *model.Trip
	tripErr    error
	positions  []model.TripPosition
	posErr     error
	lastFilter model.TripPositionFilter
}

func (r *stubRepo) GetTripByID(_ context.Context, _ uuid.UUID) (*model.Trip, error) {
	if r.tripErr != nil {
		return nil, r.tripErr
	}
	if r.trip == nil {
		return nil, domain.ErrTripNotFound
	}
	return r.trip, nil
}

func (r *stubRepo) ListTripPositions(
	_ context.Context,
	_ uuid.UUID,
	filter model.TripPositionFilter,
) ([]model.TripPosition, error) {
	r.lastFilter = filter
	if r.posErr != nil {
		return nil, r.posErr
	}
	return r.positions, nil
}

func TestUseCase_GetTripPositions_Success(t *testing.T) {
	tripID := uuid.New()
	expected := []model.TripPosition{
		{ID: 1, TripID: tripID, Latitude: 59.93, Longitude: 30.31, RecordedAt: time.Now()},
	}
	uc := get.New(&stubRepo{
		trip:      &model.Trip{ID: tripID, Status: domain.StatusActive},
		positions: expected,
	})

	got, err := uc.GetTripPositions(context.Background(), tripID)
	require.NoError(t, err)
	assert.Equal(t, expected, got)
}

func TestUseCase_GetTripPositions_TripNotFound(t *testing.T) {
	uc := get.New(&stubRepo{tripErr: domain.ErrTripNotFound})

	_, err := uc.GetTripPositions(context.Background(), uuid.New())
	require.ErrorIs(t, err, domain.ErrTripNotFound)
}

func TestUseCase_ListTripPositions_FilterAndValidation(t *testing.T) {
	tripID := uuid.New()
	from := time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)
	to := from.Add(5 * time.Minute)
	repo := &stubRepo{
		trip: &model.Trip{ID: tripID, Status: domain.StatusActive},
		positions: []model.TripPosition{
			{ID: 1, TripID: tripID, Latitude: 59.93, Longitude: 30.31, RecordedAt: from},
		},
	}
	uc := get.New(repo)

	got, err := uc.ListTripPositions(context.Background(), tripID, model.TripPositionFilter{
		From:  &from,
		To:    &to,
		Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, int32(10), repo.lastFilter.Limit)
	require.NotNil(t, repo.lastFilter.From)
	require.NotNil(t, repo.lastFilter.To)
	assert.True(t, from.Equal(*repo.lastFilter.From))
	assert.True(t, to.Equal(*repo.lastFilter.To))

	_, err = uc.ListTripPositions(context.Background(), tripID, model.TripPositionFilter{
		From: &to,
		To:   &from,
	})
	var valErr *domain.ValidationError
	require.ErrorAs(t, err, &valErr)

	_, err = uc.ListTripPositions(context.Background(), tripID, model.TripPositionFilter{
		Limit: -1,
	})
	require.ErrorAs(t, err, &valErr)
}
