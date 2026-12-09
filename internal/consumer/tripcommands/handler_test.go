package tripcommands_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"

	"github.com/505Eclypsia/template/internal/consumer/tripcommands"
	domain "github.com/505Eclypsia/template/internal/domain/trip"
	"github.com/505Eclypsia/template/internal/model"
)

const (
	testCommandsTopic = "trip.commands.v1"
	testResultDLQ     = "dlq"
)

func validCommandJSON(commandID, userID, driverID uuid.UUID) []byte {
	return []byte(fmt.Sprintf(`{
		"command_id": %q,
		"user_id": %q,
		"driver_id": %q,
		"start_point": {"latitude": 59.9398, "longitude": 30.3146},
		"end_point": {"latitude": 59.9290, "longitude": 30.3626},
		"price": 1450,
		"issued_at": "2026-08-24T12:00:00Z",
		"unknown_future_field": "ignored"
	}`, commandID, userID, driverID))
}

func TestHandler_Handle_Success(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockUC := NewMockcreateTripUseCase(ctrl)
	mockDLQ := NewMockdlqSender(ctrl)
	mockMetrics := NewMockmetrics(ctrl)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	h := tripcommands.New(mockUC, mockDLQ, logger, mockMetrics)

	cmdID := uuid.New()
	userID := uuid.New()
	driverID := uuid.New()

	rec := &kgo.Record{
		Topic:     testCommandsTopic,
		Partition: 0,
		Offset:    1,
		Value:     validCommandJSON(cmdID, userID, driverID),
	}

	mockUC.EXPECT().
		CreateFromCommand(gomock.Any(), cmdID, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ uuid.UUID, trip *model.Trip) (*model.Trip, bool, error) {
			require.Equal(t, userID, trip.UserID)
			require.Equal(t, driverID, trip.DriverID)
			require.Equal(t, int64(1450), trip.Price)
			return &model.Trip{ID: uuid.New()}, true, nil
		})
	mockMetrics.EXPECT().IncCommandsConsumed(gomock.Any(), "ok")

	require.NoError(t, h.Handle(context.Background(), rec))
}

func TestHandler_Handle_Duplicate(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockUC := NewMockcreateTripUseCase(ctrl)
	mockDLQ := NewMockdlqSender(ctrl)
	mockMetrics := NewMockmetrics(ctrl)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	h := tripcommands.New(mockUC, mockDLQ, logger, mockMetrics)

	cmdID := uuid.New()
	rec := &kgo.Record{
		Topic: testCommandsTopic,
		Value: validCommandJSON(cmdID, uuid.New(), uuid.New()),
	}

	mockUC.EXPECT().CreateFromCommand(gomock.Any(), cmdID, gomock.Any()).Return(nil, false, nil)
	mockMetrics.EXPECT().IncCommandsConsumed(gomock.Any(), "duplicate")

	require.NoError(t, h.Handle(context.Background(), rec))
}

func TestHandler_Handle_InvalidJSON(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockUC := NewMockcreateTripUseCase(ctrl)
	mockDLQ := NewMockdlqSender(ctrl)
	mockMetrics := NewMockmetrics(ctrl)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	h := tripcommands.New(mockUC, mockDLQ, logger, mockMetrics)

	rec := &kgo.Record{
		Topic:     testCommandsTopic,
		Partition: 1,
		Offset:    7,
		Value:     []byte(`{"command_id":`),
	}

	mockDLQ.EXPECT().SendToDLQ(gomock.Any(), rec, "invalid_json", gomock.Any()).Return(nil)
	mockMetrics.EXPECT().IncCommandsConsumed(gomock.Any(), testResultDLQ)

	require.NoError(t, h.Handle(context.Background(), rec))
}

func TestHandler_Handle_ValidationErrors(t *testing.T) {
	cases := []struct {
		name    string
		payload string
	}{
		{
			name:    "missing command_id",
			payload: fmt.Sprintf(`{"user_id":%q,"driver_id":%q,"start_point":{"latitude":1,"longitude":2},"end_point":{"latitude":3,"longitude":4},"price":100,"issued_at":"2026-08-24T12:00:00Z"}`, uuid.New(), uuid.New()),
		},
		{
			name:    "missing start_point",
			payload: fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"end_point":{"latitude":3,"longitude":4},"price":100,"issued_at":"2026-08-24T12:00:00Z"}`, uuid.New(), uuid.New(), uuid.New()),
		},
		{
			name:    "invalid latitude",
			payload: fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":95,"longitude":2},"end_point":{"latitude":3,"longitude":4},"price":100,"issued_at":"2026-08-24T12:00:00Z"}`, uuid.New(), uuid.New(), uuid.New()),
		},
		{
			name:    "negative price",
			payload: fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":1,"longitude":2},"end_point":{"latitude":3,"longitude":4},"price":-1,"issued_at":"2026-08-24T12:00:00Z"}`, uuid.New(), uuid.New(), uuid.New()),
		},
		{
			name:    "missing issued_at",
			payload: fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":1,"longitude":2},"end_point":{"latitude":3,"longitude":4},"price":100}`, uuid.New(), uuid.New(), uuid.New()),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			mockUC := NewMockcreateTripUseCase(ctrl)
			mockDLQ := NewMockdlqSender(ctrl)
			mockMetrics := NewMockmetrics(ctrl)
			h := tripcommands.New(mockUC, mockDLQ, nil, mockMetrics)

			rec := &kgo.Record{Topic: testCommandsTopic, Value: []byte(tc.payload)}
			mockDLQ.EXPECT().SendToDLQ(gomock.Any(), rec, "validation_error", gomock.Any()).Return(nil)
			mockMetrics.EXPECT().IncCommandsConsumed(gomock.Any(), testResultDLQ)

			require.NoError(t, h.Handle(context.Background(), rec))
		})
	}
}

func TestHandler_Handle_DriverBusyGoesToDLQ(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockUC := NewMockcreateTripUseCase(ctrl)
	mockDLQ := NewMockdlqSender(ctrl)
	mockMetrics := NewMockmetrics(ctrl)
	h := tripcommands.New(mockUC, mockDLQ, nil, mockMetrics)

	cmdID := uuid.New()
	rec := &kgo.Record{
		Topic: testCommandsTopic,
		Value: validCommandJSON(cmdID, uuid.New(), uuid.New()),
	}

	mockUC.EXPECT().CreateFromCommand(gomock.Any(), cmdID, gomock.Any()).Return(nil, false, domain.ErrDriverBusy)
	mockDLQ.EXPECT().SendToDLQ(gomock.Any(), rec, "driver_busy", domain.ErrDriverBusy).Return(nil)
	mockMetrics.EXPECT().IncCommandsConsumed(gomock.Any(), testResultDLQ)

	require.NoError(t, h.Handle(context.Background(), rec))
}

func TestHandler_Handle_DLQErrorReturnsError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockUC := NewMockcreateTripUseCase(ctrl)
	mockDLQ := NewMockdlqSender(ctrl)
	mockMetrics := NewMockmetrics(ctrl)
	h := tripcommands.New(mockUC, mockDLQ, nil, mockMetrics)

	rec := &kgo.Record{
		Topic: testCommandsTopic,
		Value: []byte(`not-json`),
	}
	dlqErr := errors.New("broker down")

	mockDLQ.EXPECT().SendToDLQ(gomock.Any(), rec, "invalid_json", gomock.Any()).Return(dlqErr)

	err := h.Handle(context.Background(), rec)
	require.ErrorIs(t, err, dlqErr)
}

func TestHandler_Handle_NilRecord(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	h := tripcommands.New(NewMockcreateTripUseCase(ctrl), NewMockdlqSender(ctrl), nil, nil)
	require.Error(t, h.Handle(context.Background(), nil))
}
