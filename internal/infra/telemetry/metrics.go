package telemetry

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type BusinessMetrics struct {
	meter metric.Meter

	tripsCreated   metric.Int64Counter
	tripsCompleted metric.Int64Counter

	// ЛР3
	positionsSaved      metric.Int64Counter
	staleChecks         metric.Int64Counter
	positionRequests    metric.Int64Counter
	positionReqDuration metric.Float64Histogram

	// ЛР4
	rpcServerDuration        metric.Float64Histogram
	rpcClientDuration        metric.Float64Histogram
	messagingPublishDuration metric.Float64Histogram
	eventsPublished          metric.Int64Counter
	commandsConsumed         metric.Int64Counter
}

var Metrics *BusinessMetrics

func InitBusinessMetrics() error {
	meter := otel.GetMeterProvider().Meter("trip-service")

	created, err := meter.Int64Counter("tripgo.trips.created",
		metric.WithDescription("Total number of created trips"),
	)
	if err != nil {
		return err
	}

	completed, err := meter.Int64Counter("tripgo.trips.completed",
		metric.WithDescription("Total number of completed trips"),
	)
	if err != nil {
		return err
	}

	saved, err := meter.Int64Counter("tripgo.positions.saved",
		metric.WithDescription("Total number of saved trip positions"),
	)
	if err != nil {
		return err
	}

	staleChecks, err := meter.Int64Counter("tripgo.stale_checks",
		metric.WithDescription("Results of putting stale trips into the queue (queued, duplicate, dropped)"),
	)
	if err != nil {
		return err
	}

	requests, err := meter.Int64Counter("tripgo.position_requests",
		metric.WithDescription("Results of position requests to Push Service (success, error, dropped)"),
	)
	if err != nil {
		return err
	}

	duration, err := meter.Float64Histogram("tripgo.position_requests.duration",
		metric.WithDescription("Duration of position requests to Push Service"),
		metric.WithUnit("s"),
	)
	if err != nil {
		return err
	}

	rpcServerDur, err := meter.Float64Histogram("rpc.server.duration",
		metric.WithDescription("Duration of incoming gRPC server calls"),
		metric.WithUnit("s"),
	)
	if err != nil {
		return err
	}

	rpcClientDur, err := meter.Float64Histogram("rpc.client.duration",
		metric.WithDescription("Duration of outgoing gRPC client calls"),
		metric.WithUnit("s"),
	)
	if err != nil {
		return err
	}

	publishDur, err := meter.Float64Histogram("messaging.publish.duration",
		metric.WithDescription("Duration of publishing messages to Kafka"),
		metric.WithUnit("s"),
	)
	if err != nil {
		return err
	}

	eventsPub, err := meter.Int64Counter("tripgo.events.published",
		metric.WithDescription("Total number of published domain events"),
	)
	if err != nil {
		return err
	}

	cmdsConsumed, err := meter.Int64Counter("tripgo.commands.consumed",
		metric.WithDescription("Total number of consumed trip commands"),
	)
	if err != nil {
		return err
	}

	Metrics = &BusinessMetrics{
		meter:                    meter,
		tripsCreated:             created,
		tripsCompleted:           completed,
		positionsSaved:           saved,
		staleChecks:              staleChecks,
		positionRequests:         requests,
		positionReqDuration:      duration,
		rpcServerDuration:        rpcServerDur,
		rpcClientDuration:        rpcClientDur,
		messagingPublishDuration: publishDur,
		eventsPublished:          eventsPub,
		commandsConsumed:         cmdsConsumed,
	}
	return nil
}

func (m *BusinessMetrics) IncTripsCreated(ctx context.Context) {
	if m != nil && m.tripsCreated != nil {
		m.tripsCreated.Add(ctx, 1)
	}
}

func (m *BusinessMetrics) IncTripsCompleted(ctx context.Context) {
	if m != nil && m.tripsCompleted != nil {
		m.tripsCompleted.Add(ctx, 1)
	}
}

func (m *BusinessMetrics) IncPositionsSaved(ctx context.Context) {
	if m != nil && m.positionsSaved != nil {
		m.positionsSaved.Add(ctx, 1)
	}
}

func (m *BusinessMetrics) IncStaleCheck(ctx context.Context, result string) {
	if m != nil && m.staleChecks != nil {
		m.staleChecks.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	}
}

func (m *BusinessMetrics) IncPositionRequest(ctx context.Context, result string) {
	if m != nil && m.positionRequests != nil {
		m.positionRequests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	}
}

func (m *BusinessMetrics) RecordPositionRequestDuration(ctx context.Context, d time.Duration, result string) {
	if m != nil && m.positionReqDuration != nil {
		m.positionReqDuration.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("result", result)))
	}
}

func (m *BusinessMetrics) RecordRPCServerDuration(ctx context.Context, d time.Duration, method, grpcCode string) {
	if m != nil && m.rpcServerDuration != nil {
		m.rpcServerDuration.Record(ctx, d.Seconds(), metric.WithAttributes(
			attribute.String("rpc.method", method),
			attribute.String("rpc.grpc.status_code", grpcCode),
		))
	}
}

func (m *BusinessMetrics) RecordRPCClientDuration(ctx context.Context, d time.Duration, method, grpcCode string) {
	if m != nil && m.rpcClientDuration != nil {
		m.rpcClientDuration.Record(ctx, d.Seconds(), metric.WithAttributes(
			attribute.String("rpc.method", method),
			attribute.String("rpc.grpc.status_code", grpcCode),
		))
	}
}

func (m *BusinessMetrics) RecordMessagingPublishDuration(ctx context.Context, d time.Duration, destination string) {
	if m != nil && m.messagingPublishDuration != nil {
		m.messagingPublishDuration.Record(ctx, d.Seconds(), metric.WithAttributes(
			attribute.String("messaging.destination.name", destination),
		))
	}
}

func (m *BusinessMetrics) IncEventsPublished(ctx context.Context, eventType, result string) {
	if m != nil && m.eventsPublished != nil {
		m.eventsPublished.Add(ctx, 1, metric.WithAttributes(
			attribute.String("event_type", eventType),
			attribute.String("result", result),
		))
	}
}

func (m *BusinessMetrics) IncCommandsConsumed(ctx context.Context, result string) {
	if m != nil && m.commandsConsumed != nil {
		m.commandsConsumed.Add(ctx, 1, metric.WithAttributes(
			attribute.String("result", result),
		))
	}
}

func (m *BusinessMetrics) RegisterConsumerLagGauge(lag func(context.Context) int64) (metric.Registration, error) {
	if m == nil || m.meter == nil {
		return nil, nil
	}

	lagGauge, err := m.meter.Int64ObservableGauge(
		"tripgo.consumer.lag",
		metric.WithDescription("Current Kafka consumer group lag across topic partitions"),
	)
	if err != nil {
		return nil, err
	}

	return m.meter.RegisterCallback(
		func(ctx context.Context, o metric.Observer) error {
			if lag != nil {
				o.ObserveInt64(lagGauge, lag(ctx))
			}
			return nil
		},
		lagGauge,
	)
}

func (m *BusinessMetrics) RegisterPositionGauges(
	queueLen func() int,
	activeWorkers func() int64,
) (metric.Registration, error) {
	if m == nil || m.meter == nil {
		return nil, nil
	}

	queueGauge, err := m.meter.Int64ObservableGauge(
		"tripgo.position_requests.queue.size",
		metric.WithDescription("Current number of trips waiting in the position request queue"),
	)
	if err != nil {
		return nil, err
	}

	workersGauge, err := m.meter.Int64ObservableGauge(
		"tripgo.position_requests.workers.active",
		metric.WithDescription("Current number of workers busy with a position request"),
	)
	if err != nil {
		return nil, err
	}

	return m.meter.RegisterCallback(
		func(_ context.Context, o metric.Observer) error {
			if queueLen != nil {
				o.ObserveInt64(queueGauge, int64(queueLen()))
			}
			if activeWorkers != nil {
				o.ObserveInt64(workersGauge, activeWorkers())
			}
			return nil
		},
		queueGauge,
		workersGauge,
	)
}
