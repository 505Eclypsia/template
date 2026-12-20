package get_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	tripv1 "github.com/505Eclypsia/template/internal/generated/trip/v1"
	"github.com/505Eclypsia/template/internal/grpc/tripposition/get"
	"github.com/505Eclypsia/template/internal/model"
)

func TestHandler_ListPositions_FiltersAndValidation(t *testing.T) {
	tripID := uuid.New()
	from := time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)
	to := from.Add(10 * time.Minute)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("forwards from, to and limit", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		uc := NewMockuseCase(ctrl)

		uc.EXPECT().ListTripPositions(gomock.Any(), tripID, gomock.Any()).DoAndReturn(
			func(_ context.Context, _ uuid.UUID, filter model.TripPositionFilter) ([]model.TripPosition, error) {
				require.NotNil(t, filter.From)
				require.NotNil(t, filter.To)
				assert.True(t, from.Equal(*filter.From))
				assert.True(t, to.Equal(*filter.To))
				assert.Equal(t, int32(5), filter.Limit)
				return []model.TripPosition{
					{ID: 1, TripID: tripID, Latitude: 59.93, Longitude: 30.31, RecordedAt: from},
				}, nil
			},
		)

		h := get.New(uc, logger)
		resp, err := h.ListPositions(context.Background(), &tripv1.ListPositionsRequest{
			TripId: tripID.String(),
			From:   timestamppb.New(from),
			To:     timestamppb.New(to),
			Limit:  5,
		})
		require.NoError(t, err)
		require.Len(t, resp.GetPositions(), 1)
	})

	t.Run("rejects invalid filters with InvalidArgument", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		h := get.New(NewMockuseCase(ctrl), logger)

		cases := []*tripv1.ListPositionsRequest{
			{
				TripId: tripID.String(),
				From:   timestamppb.New(to),
				To:     timestamppb.New(from),
			},
			{
				TripId: tripID.String(),
				Limit:  -1,
			},
			{
				TripId: tripID.String(),
				From:   &timestamppb.Timestamp{Seconds: -1, Nanos: -1},
			},
		}

		for _, req := range cases {
			_, err := h.ListPositions(context.Background(), req)
			require.Error(t, err)
			assert.Equal(t, codes.InvalidArgument, status.Code(err))
		}
	})
}
