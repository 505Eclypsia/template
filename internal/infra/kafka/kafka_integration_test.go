//go:build integration

package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/505Eclypsia/template/internal/consumer/tripcommands"
	"github.com/505Eclypsia/template/internal/infra/postgres/transaction"
	"github.com/505Eclypsia/template/internal/infra/telemetry"
	"github.com/505Eclypsia/template/internal/model"
	repoTrip "github.com/505Eclypsia/template/internal/repository/trip"
	tripCreateUC "github.com/505Eclypsia/template/internal/usecase/trip/create"
)

func integrationBrokers() []string {
	raw := os.Getenv("BROKER_BROKERS")
	if strings.TrimSpace(raw) == "" {
		return []string{"localhost:24092"}
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func integrationDSN() string {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		//nolint:gosec // учебный локальный DSN для интеграционных тестов
		dsn = "postgres://tripgo:tripgo@localhost:24032/tripgo?sslmode=disable"
	}
	return dsn
}

func TestKafka_CommandsConsumerAndDLQEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	require.NoError(t, telemetry.InitBusinessMetrics())

	pool, err := pgxpool.New(ctx, integrationDSN())
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	brokers := integrationBrokers()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	producer, err := NewProducer(brokers, testTopic, 3*time.Second, logger, telemetry.Metrics)
	require.NoError(t, err)
	t.Cleanup(producer.Close)

	dlqSender, err := producer.NewDLQSender(testDLQTopic)
	require.NoError(t, err)

	repo := repoTrip.NewTripRepo(pool, 3*time.Second)
	txManager := transaction.NewTxManager(pool)
	createUC := tripCreateUC.New(repo, txManager, telemetry.Metrics)
	handler := tripcommands.New(createUC, dlqSender, logger, telemetry.Metrics)

	endOffset := kgo.NewOffset().AtEnd()
	group := "trip-service-it-" + uuid.NewString()
	consumer, err := NewConsumer(ConsumerConfig{
		Brokers:     brokers,
		Topic:       testCommandsTopic,
		Group:       group,
		ResetOffset: &endOffset,
	}, handler, logger)
	require.NoError(t, err)

	consumer.Start(ctx)
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = consumer.Stop(stopCtx)
	})

	select {
	case <-consumer.assignedCh:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for partition assignment: %v", ctx.Err())
	}

	rawClient, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	t.Cleanup(rawClient.Close)

	cmdID := uuid.New()
	userID := uuid.New()
	driverID := uuid.New()
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DELETE FROM trips WHERE driver_id = $1", driverID)
	})

	validPayload := fmt.Sprintf(`{
		"command_id": %q,
		"user_id": %q,
		"driver_id": %q,
		"start_point": {"latitude": 59.9398, "longitude": 30.3146},
		"end_point": {"latitude": 59.9290, "longitude": 30.3626},
		"price": 1450,
		"issued_at": "2026-08-24T12:00:00Z"
	}`, cmdID, userID, driverID)

	rec := &kgo.Record{
		Topic: testCommandsTopic,
		Key:   []byte(driverID.String()),
		Value: []byte(validPayload),
	}
	require.NoError(t, rawClient.ProduceSync(ctx, rec).FirstErr())

	require.Eventually(t, func() bool {
		processed, checkErr := repo.HasProcessedCommand(ctx, cmdID)
		return checkErr == nil && processed
	}, 10*time.Second, 100*time.Millisecond)

	// Send duplicate command_id — should not create another trip or error.
	require.NoError(t, rawClient.ProduceSync(ctx, rec).FirstErr())

	var tripCount int
	err = pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", driverID).Scan(&tripCount)
	require.NoError(t, err)
	assert.Equal(t, 1, tripCount)

	// Verify DLQ routing for malformed JSON.
	dlqReader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(testDLQTopic),
		kgo.ConsumeResetOffset(endOffset),
	)
	require.NoError(t, err)
	t.Cleanup(dlqReader.Close)

	badKey := []byte("bad-" + uuid.NewString())
	require.NoError(t, rawClient.ProduceSync(ctx, &kgo.Record{
		Topic: testCommandsTopic,
		Key:   badKey,
		Value: []byte(`{"invalid":`),
	}).FirstErr())

	var foundDLQ bool
	for !foundDLQ {
		fetches := dlqReader.PollFetches(ctx)
		if fetches.Err() != nil && ctx.Err() != nil {
			t.Fatalf("did not receive DLQ message before timeout: %v", ctx.Err())
		}
		fetches.EachRecord(func(dlqRec *kgo.Record) {
			if string(dlqRec.Key) != string(badKey) {
				return
			}
			headers := make(map[string]string, len(dlqRec.Headers))
			for _, h := range dlqRec.Headers {
				headers[h.Key] = string(h.Value)
			}
			assert.Equal(t, "invalid_json", headers["dlq.reason"])
			assert.Equal(t, testCommandsTopic, headers["dlq.original_topic"])
			foundDLQ = true
		})
	}

	// Verify TripCompletedEvent publishing to real Redpanda.
	eventsReader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(testTopic),
		kgo.ConsumeResetOffset(endOffset),
	)
	require.NoError(t, err)
	t.Cleanup(eventsReader.Close)

	finishedTripID := uuid.New()
	now := time.Now().UTC()
	err = producer.PublishTripCompleted(ctx, &model.Trip{
		ID:         finishedTripID,
		UserID:     userID,
		DriverID:   driverID,
		Price:      1450,
		StartedAt:  now.Add(-5 * time.Minute),
		FinishedAt: &now,
	})
	require.NoError(t, err)

	var foundEvent bool
	for !foundEvent {
		fetches := eventsReader.PollFetches(ctx)
		if fetches.Err() != nil && ctx.Err() != nil {
			t.Fatalf("did not receive trip completed event before timeout: %v", ctx.Err())
		}
		fetches.EachRecord(func(evtRec *kgo.Record) {
			if string(evtRec.Key) != finishedTripID.String() {
				return
			}
			var evt tripCompletedEvent
			require.NoError(t, json.Unmarshal(evtRec.Value, &evt))
			assert.Equal(t, EventTypeTripCompleted, evt.EventType)
			assert.Equal(t, finishedTripID.String(), evt.TripID)
			foundEvent = true
		})
	}
}
