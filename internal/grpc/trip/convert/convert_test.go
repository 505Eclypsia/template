package convert_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	domain "github.com/505Eclypsia/template/internal/domain/trip"
	"github.com/505Eclypsia/template/internal/grpc/trip/convert"
	"github.com/505Eclypsia/template/internal/model"
)

func TestTripConversion_RoundTripAndNilFields(t *testing.T) {
	now := time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)
	finished := now.Add(15 * time.Minute)
	lastPos := now.Add(5 * time.Minute)

	t.Run("full completed trip", func(t *testing.T) {
		src := &model.Trip{
			ID:             uuid.New(),
			UserID:         uuid.New(),
			DriverID:       uuid.New(),
			StartLatitude:  59.9398,
			StartLongitude: 30.3146,
			EndLatitude:    59.9290,
			EndLongitude:   30.3626,
			Price:          1450,
			Status:         domain.StatusCompleted,
			StartedAt:      now,
			FinishedAt:     &finished,
			LastPositionAt: &lastPos,
		}

		pb := convert.TripToProto(src)
		require.NotNil(t, pb)
		got, err := convert.ProtoToTrip(pb)
		require.NoError(t, err)
		assert.Equal(t, src, got)
	})

	t.Run("active trip with nil optional times and zero time", func(t *testing.T) {
		src := &model.Trip{
			ID:             uuid.New(),
			UserID:         uuid.New(),
			DriverID:       uuid.New(),
			StartLatitude:  59.9,
			StartLongitude: 30.3,
			EndLatitude:    59.8,
			EndLongitude:   30.4,
			Price:          500,
			Status:         domain.StatusActive,
			StartedAt:      time.Time{},
			FinishedAt:     nil,
			LastPositionAt: nil,
		}

		pb := convert.TripToProto(src)
		require.NotNil(t, pb)
		assert.Nil(t, pb.GetStartedAt())
		assert.Nil(t, pb.GetFinishedAt())
		assert.Nil(t, pb.GetLastPositionAt())

		got, err := convert.ProtoToTrip(pb)
		require.NoError(t, err)
		assert.True(t, got.StartedAt.IsZero())
		assert.Nil(t, got.FinishedAt)
		assert.Nil(t, got.LastPositionAt)
		assert.Equal(t, src.Status, got.Status)
	})

	t.Run("nil pointers", func(t *testing.T) {
		assert.Nil(t, convert.TripToProto(nil))
		gotTrip, err := convert.ProtoToTrip(nil)
		require.NoError(t, err)
		assert.Nil(t, gotTrip)

		assert.Nil(t, convert.TimePtrToProto(nil))
		zero := time.Time{}
		assert.Nil(t, convert.TimePtrToProto(&zero))
		assert.True(t, convert.ProtoToTime(nil).IsZero())
		assert.Nil(t, convert.ProtoToTimePtr(nil))
	})
}

func TestPositionConversion_RoundTripAndNil(t *testing.T) {
	recorded := time.Date(2026, 9, 1, 10, 5, 0, 0, time.UTC)

	src := &model.TripPosition{
		ID:         42,
		TripID:     uuid.New(),
		Latitude:   59.9343,
		Longitude:  30.3351,
		RecordedAt: recorded,
	}

	pb := convert.PositionToProto(src)
	require.NotNil(t, pb)
	got, err := convert.ProtoToPosition(pb)
	require.NoError(t, err)
	assert.Equal(t, src, got)

	assert.Nil(t, convert.PositionToProto(nil))
	gotNil, err := convert.ProtoToPosition(nil)
	require.NoError(t, err)
	assert.Nil(t, gotNil)

	zeroPos := &model.TripPosition{ID: 1, TripID: src.TripID}
	pbZero := convert.PositionToProto(zeroPos)
	assert.Nil(t, pbZero.GetRecordedAt())
}
