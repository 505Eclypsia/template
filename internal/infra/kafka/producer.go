package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/505Eclypsia/template/internal/model"
)

const (
	EventTypeTripCompleted = "trip.completed"

	contentTypeJSON    = "application/json"
	publishResultOK    = "ok"
	publishResultError = "error"
)

type recordProducer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
	Close()
}

type producerMetrics interface {
	RecordMessagingPublishDuration(ctx context.Context, d time.Duration, destination string)
	IncEventsPublished(ctx context.Context, eventType, result string)
}

type Producer struct {
	client         recordProducer
	topic          string
	publishTimeout time.Duration
	logger         *slog.Logger
	metrics        producerMetrics
	tracer         trace.Tracer
	nowFn          func() time.Time
}

func NewProducer(
	brokers []string,
	topic string,
	publishTimeout time.Duration,
	logger *slog.Logger,
	metrics producerMetrics,
) (*Producer, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka brokers must not be empty")
	}
	if topic == "" {
		return nil, errors.New("trip events topic must not be empty")
	}
	if publishTimeout <= 0 {
		return nil, errors.New("broker publish timeout must be positive")
	}

	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, fmt.Errorf("create kafka producer client: %w", err)
	}

	return newProducerWithClient(client, topic, publishTimeout, logger, metrics), nil
}

func newProducerWithClient(
	client recordProducer,
	topic string,
	publishTimeout time.Duration,
	logger *slog.Logger,
	metrics producerMetrics,
) *Producer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Producer{
		client:         client,
		topic:          topic,
		publishTimeout: publishTimeout,
		logger:         logger,
		metrics:        metrics,
		tracer:         otel.Tracer("trip-service/infra/kafka"),
		nowFn:          time.Now,
	}
}

func (p *Producer) Close() {
	if p != nil && p.client != nil {
		p.client.Close()
	}
}

type tripCompletedEvent struct {
	EventID    string    `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     string    `json:"trip_id"`
	UserID     string    `json:"user_id"`
	DriverID   string    `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func (p *Producer) PublishTripCompleted(ctx context.Context, trip *model.Trip) error {
	if trip == nil {
		return errors.New("trip must not be nil")
	}

	occurredAt := p.nowFn().UTC()
	finishedAt := occurredAt
	if trip.FinishedAt != nil && !trip.FinishedAt.IsZero() {
		finishedAt = trip.FinishedAt.UTC()
	}

	eventID := uuid.NewString()
	payload, err := json.Marshal(tripCompletedEvent{
		EventID:    eventID,
		EventType:  EventTypeTripCompleted,
		TripID:     trip.ID.String(),
		UserID:     trip.UserID.String(),
		DriverID:   trip.DriverID.String(),
		Price:      trip.Price,
		StartedAt:  trip.StartedAt.UTC(),
		FinishedAt: finishedAt,
		OccurredAt: occurredAt,
	})
	if err != nil {
		return fmt.Errorf("marshal trip completed event: %w", err)
	}

	ctx, span := p.tracer.Start(ctx, "kafka.produce "+p.topic, trace.WithSpanKind(trace.SpanKindProducer))
	defer span.End()

	span.SetAttributes(
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination.name", p.topic),
		attribute.String("trip.id", trip.ID.String()),
		attribute.String("event.id", eventID),
		attribute.String("event.type", EventTypeTripCompleted),
	)

	headers := headerCarrier{
		{Key: "event_type", Value: []byte(EventTypeTripCompleted)},
		{Key: "event_id", Value: []byte(eventID)},
		{Key: "content-type", Value: []byte(contentTypeJSON)},
	}

	pubCtx, cancel := context.WithTimeout(ctx, p.publishTimeout)
	defer cancel()

	otel.GetTextMapPropagator().Inject(pubCtx, &headers)

	record := &kgo.Record{
		Topic:   p.topic,
		Key:     []byte(trip.ID.String()),
		Value:   payload,
		Headers: headers,
	}

	start := time.Now()
	err = p.client.ProduceSync(pubCtx, record).FirstErr()
	elapsed := time.Since(start)

	if p.metrics != nil {
		p.metrics.RecordMessagingPublishDuration(ctx, elapsed, p.topic)
	}

	if err != nil {
		if p.metrics != nil {
			p.metrics.IncEventsPublished(ctx, EventTypeTripCompleted, publishResultError)
		}
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
		p.logger.ErrorContext(ctx, "publish trip completed event",
			"trip_id", trip.ID,
			"event_id", eventID,
			"topic", p.topic,
			"error", err,
		)
		return fmt.Errorf("produce trip completed event: %w", err)
	}

	if p.metrics != nil {
		p.metrics.IncEventsPublished(ctx, EventTypeTripCompleted, publishResultOK)
	}
	return nil
}

type headerCarrier []kgo.RecordHeader

func (c *headerCarrier) Get(key string) string {
	for _, h := range *c {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c *headerCarrier) Set(key, value string) {
	for i := range *c {
		if (*c)[i].Key == key {
			(*c)[i].Value = []byte(value)
			return
		}
	}
	*c = append(*c, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (c *headerCarrier) Keys() []string {
	keys := make([]string, 0, len(*c))
	for _, h := range *c {
		keys = append(keys, h.Key)
	}
	return keys
}
