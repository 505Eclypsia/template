package tripcommands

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

	domain "github.com/505Eclypsia/template/internal/domain/trip"
	"github.com/505Eclypsia/template/internal/model"
)

const (
	resultOK        = "ok"
	resultDuplicate = "duplicate"
	resultDLQ       = "dlq"

	reasonInvalidJSON     = "invalid_json"
	reasonValidationError = "validation_error"
	reasonDriverBusy      = "driver_busy"
	reasonProcessingError = "processing_error"
)

type Handler struct {
	useCase createTripUseCase
	dlq     dlqSender
	logger  *slog.Logger
	metrics metrics
	tracer  trace.Tracer
}

func New(useCase createTripUseCase, dlq dlqSender, logger *slog.Logger, metrics metrics) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		useCase: useCase,
		dlq:     dlq,
		logger:  logger,
		metrics: metrics,
		tracer:  otel.Tracer("trip-service/consumer/tripcommands"),
	}
}

type pointPayload struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type commandPayload struct {
	CommandID  string        `json:"command_id"`
	UserID     string        `json:"user_id"`
	DriverID   string        `json:"driver_id"`
	StartPoint *pointPayload `json:"start_point"`
	EndPoint   *pointPayload `json:"end_point"`
	Price      *int64        `json:"price"`
	IssuedAt   *time.Time    `json:"issued_at"`
}

func (h *Handler) Handle(ctx context.Context, rec *kgo.Record) error {
	if rec == nil {
		return errors.New("kafka record must not be nil")
	}

	ctx = otel.GetTextMapPropagator().Extract(ctx, recordHeaderCarrier(rec.Headers))
	ctx, span := h.tracer.Start(ctx, "kafka.consume "+rec.Topic, trace.WithSpanKind(trace.SpanKindConsumer))
	defer span.End()

	span.SetAttributes(
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination.name", rec.Topic),
		attribute.Int64("messaging.kafka.partition", int64(rec.Partition)),
		attribute.Int64("messaging.kafka.offset", rec.Offset),
	)

	commandID, tripModel, reason, err := parseAndValidate(rec.Value)
	if err != nil {
		return h.sendDLQ(ctx, span, rec, reason, err)
	}

	span.SetAttributes(attribute.String("command.id", commandID.String()))

	createdTrip, created, err := h.useCase.CreateFromCommand(ctx, commandID, tripModel)
	if err != nil {
		return h.sendDLQ(ctx, span, rec, classifyErrorReason(err), err)
	}

	if !created {
		h.recordConsumed(ctx, resultDuplicate)
		return nil
	}

	span.SetAttributes(attribute.String("trip.id", createdTrip.ID.String()))
	h.recordConsumed(ctx, resultOK)
	return nil
}

func (h *Handler) sendDLQ(ctx context.Context, span trace.Span, rec *kgo.Record, reason string, cause error) error {
	span.SetAttributes(attribute.String("dlq.reason", reason))
	span.RecordError(cause)
	span.SetStatus(otelcodes.Error, cause.Error())

	h.logger.ErrorContext(ctx, "trip command failed, routing to dlq",
		"topic", rec.Topic,
		"partition", rec.Partition,
		"offset", rec.Offset,
		"reason", reason,
		"error", cause,
	)

	if err := h.dlq.SendToDLQ(ctx, rec, reason, cause); err != nil {
		h.logger.ErrorContext(ctx, "send trip command to dlq failed",
			"topic", rec.Topic,
			"partition", rec.Partition,
			"offset", rec.Offset,
			"reason", reason,
			"error", err,
		)
		return err
	}

	h.recordConsumed(ctx, resultDLQ)
	return nil
}

func (h *Handler) recordConsumed(ctx context.Context, result string) {
	if h.metrics != nil {
		h.metrics.IncCommandsConsumed(ctx, result)
	}
}

func parseAndValidate(raw []byte) (uuid.UUID, *model.Trip, string, error) {
	var payload commandPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return uuid.Nil, nil, reasonInvalidJSON, fmt.Errorf("unmarshal create trip command: %w", err)
	}

	commandID, err := parseRequiredUUID("command_id", payload.CommandID)
	if err != nil {
		return uuid.Nil, nil, reasonValidationError, err
	}
	userID, err := parseRequiredUUID("user_id", payload.UserID)
	if err != nil {
		return uuid.Nil, nil, reasonValidationError, err
	}
	driverID, err := parseRequiredUUID("driver_id", payload.DriverID)
	if err != nil {
		return uuid.Nil, nil, reasonValidationError, err
	}

	if err := validatePoint("start_point", payload.StartPoint); err != nil {
		return uuid.Nil, nil, reasonValidationError, err
	}
	if err := validatePoint("end_point", payload.EndPoint); err != nil {
		return uuid.Nil, nil, reasonValidationError, err
	}

	if payload.Price == nil {
		return uuid.Nil, nil, reasonValidationError, &domain.ValidationError{Field: "price", Message: "price is required"}
	}
	if *payload.Price < 0 {
		return uuid.Nil, nil, reasonValidationError, &domain.ValidationError{Field: "price", Message: "price cannot be negative"}
	}

	if payload.IssuedAt == nil || payload.IssuedAt.IsZero() {
		return uuid.Nil, nil, reasonValidationError, &domain.ValidationError{Field: "issued_at", Message: "issued_at is required"}
	}

	return commandID, &model.Trip{
		UserID:         userID,
		DriverID:       driverID,
		StartLatitude:  *payload.StartPoint.Latitude,
		StartLongitude: *payload.StartPoint.Longitude,
		EndLatitude:    *payload.EndPoint.Latitude,
		EndLongitude:   *payload.EndPoint.Longitude,
		Price:          *payload.Price,
	}, "", nil
}

func parseRequiredUUID(field, raw string) (uuid.UUID, error) {
	if raw == "" {
		return uuid.Nil, &domain.ValidationError{Field: field, Message: "must not be empty"}
	}
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, &domain.ValidationError{Field: field, Message: "must be a valid uuid"}
	}
	return id, nil
}

func validatePoint(field string, p *pointPayload) error {
	if p == nil {
		return &domain.ValidationError{Field: field, Message: "must not be empty"}
	}
	if p.Latitude == nil {
		return &domain.ValidationError{Field: field + ".latitude", Message: "latitude is required"}
	}
	if p.Longitude == nil {
		return &domain.ValidationError{Field: field + ".longitude", Message: "longitude is required"}
	}
	return domain.ValidateCoordinates(field, *p.Latitude, *p.Longitude)
}

func classifyErrorReason(err error) string {
	if errors.Is(err, domain.ErrDriverBusy) {
		return reasonDriverBusy
	}
	var valErr *domain.ValidationError
	if errors.As(err, &valErr) {
		return reasonValidationError
	}
	return reasonProcessingError
}

type recordHeaderCarrier []kgo.RecordHeader

func (c recordHeaderCarrier) Get(key string) string {
	for _, h := range c {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c recordHeaderCarrier) Set(_, _ string) {}

func (c recordHeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for _, h := range c {
		keys = append(keys, h.Key)
	}
	return keys
}
