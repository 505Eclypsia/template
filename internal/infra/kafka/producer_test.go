package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/goleak"

	domain "github.com/505Eclypsia/template/internal/domain/trip"
	"github.com/505Eclypsia/template/internal/model"
)

const (
	testTopic  = "trip.events.v1"
	testBroker = "localhost:19092"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type fakeRecordProducer struct {
	records []*kgo.Record
	err     error
	closed  bool
}

func (f *fakeRecordProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	res := make(kgo.ProduceResults, 0, len(rs))
	for _, r := range rs {
		f.records = append(f.records, r)
		res = append(res, kgo.ProduceResult{Record: r, Err: f.err})
	}
	return res
}

func (f *fakeRecordProducer) Close() {
	f.closed = true
}

type fakeProducerMetrics struct {
	durations []string
	results   []string
}

func (m *fakeProducerMetrics) RecordMessagingPublishDuration(_ context.Context, _ time.Duration, destination string) {
	m.durations = append(m.durations, destination)
}

func (m *fakeProducerMetrics) IncEventsPublished(_ context.Context, eventType, result string) {
	m.results = append(m.results, eventType+":"+result)
}

func TestNewProducer_Validation(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	p, err := NewProducer(nil, testTopic, time.Second, logger, nil)
	require.Error(t, err)
	assert.Nil(t, p)

	p, err = NewProducer([]string{testBroker}, "", time.Second, logger, nil)
	require.Error(t, err)
	assert.Nil(t, p)

	p, err = NewProducer([]string{testBroker}, testTopic, 0, logger, nil)
	require.Error(t, err)
	assert.Nil(t, p)
}

func TestProducer_PublishTripCompleted_Success(t *testing.T) {
	fakeClient := &fakeRecordProducer{}
	fakeMetrics := &fakeProducerMetrics{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	p := newProducerWithClient(fakeClient, testTopic, time.Second, logger, fakeMetrics)
	fixedNow := time.Date(2026, 8, 24, 12, 18, 5, 0, time.UTC)
	p.nowFn = func() time.Time { return fixedNow }

	startedAt := time.Date(2026, 8, 24, 12, 0, 0, 0, time.FixedZone("MSK", 3*3600))
	finishedAt := time.Date(2026, 8, 24, 15, 18, 0, 0, time.FixedZone("MSK", 3*3600))
	trip := &model.Trip{
		ID:         uuid.New(),
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		Price:      1450,
		Status:     domain.StatusCompleted,
		StartedAt:  startedAt,
		FinishedAt: &finishedAt,
	}

	err := p.PublishTripCompleted(context.Background(), trip)
	require.NoError(t, err)

	require.Len(t, fakeClient.records, 1)
	rec := fakeClient.records[0]
	assert.Equal(t, testTopic, rec.Topic)
	assert.Equal(t, trip.ID.String(), string(rec.Key))

	headers := make(map[string]string, len(rec.Headers))
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	assert.Equal(t, EventTypeTripCompleted, headers["event_type"])
	assert.Equal(t, "application/json", headers["content-type"])
	assert.NotEmpty(t, headers["event_id"])

	var payload tripCompletedEvent
	require.NoError(t, json.Unmarshal(rec.Value, &payload))
	assert.Equal(t, headers["event_id"], payload.EventID)
	_, err = uuid.Parse(payload.EventID)
	require.NoError(t, err)
	assert.Equal(t, EventTypeTripCompleted, payload.EventType)
	assert.Equal(t, trip.ID.String(), payload.TripID)
	assert.Equal(t, trip.UserID.String(), payload.UserID)
	assert.Equal(t, trip.DriverID.String(), payload.DriverID)
	assert.Equal(t, int64(1450), payload.Price)
	assert.True(t, payload.StartedAt.Equal(startedAt.UTC()))
	assert.True(t, payload.FinishedAt.Equal(finishedAt.UTC()))
	assert.True(t, payload.OccurredAt.Equal(fixedNow))

	assert.Equal(t, []string{testTopic}, fakeMetrics.durations)
	assert.Equal(t, []string{EventTypeTripCompleted + ":ok"}, fakeMetrics.results)

	p.Close()
	assert.True(t, fakeClient.closed)
}

func TestProducer_PublishTripCompleted_BrokerError(t *testing.T) {
	brokerErr := errors.New("broker down")
	fakeClient := &fakeRecordProducer{err: brokerErr}
	fakeMetrics := &fakeProducerMetrics{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	p := newProducerWithClient(fakeClient, testTopic, time.Second, logger, fakeMetrics)

	now := time.Now().UTC()
	trip := &model.Trip{
		ID:         uuid.New(),
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		Price:      500,
		Status:     domain.StatusCompleted,
		StartedAt:  now.Add(-10 * time.Minute),
		FinishedAt: &now,
	}

	err := p.PublishTripCompleted(context.Background(), trip)
	require.ErrorIs(t, err, brokerErr)
	assert.Equal(t, []string{testTopic}, fakeMetrics.durations)
	assert.Equal(t, []string{EventTypeTripCompleted + ":error"}, fakeMetrics.results)
}

func TestProducer_PublishTripCompleted_NilTrip(t *testing.T) {
	p := newProducerWithClient(&fakeRecordProducer{}, testTopic, time.Second, nil, nil)
	require.Error(t, p.PublishTripCompleted(context.Background(), nil))
}
