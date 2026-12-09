package telemetry_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/505Eclypsia/template/internal/infra/telemetry"
)

func TestRegisterPositionGauges(t *testing.T) {
	prevProvider := otel.GetMeterProvider()
	prevMetrics := telemetry.Metrics
	t.Cleanup(func() {
		otel.SetMeterProvider(prevProvider)
		telemetry.Metrics = prevMetrics
	})

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)

	require.NoError(t, telemetry.InitBusinessMetrics())

	var queueLen atomic.Int64
	var activeWorkers atomic.Int64
	queueLen.Store(7)
	activeWorkers.Store(3)

	reg, err := telemetry.Metrics.RegisterPositionGauges(
		func() int { return int(queueLen.Load()) },
		activeWorkers.Load,
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		if reg != nil {
			_ = reg.Unregister()
		}
	})

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	values := make(map[string]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			g, ok := m.Data.(metricdata.Gauge[int64])
			if !ok {
				continue
			}
			require.Len(t, g.DataPoints, 1)
			values[m.Name] = g.DataPoints[0].Value
		}
	}

	assert.Equal(t, int64(7), values["tripgo.position_requests.queue.size"])
	assert.Equal(t, int64(3), values["tripgo.position_requests.workers.active"])
}

func TestRecordRPCClientDuration(t *testing.T) {
	prevProvider := otel.GetMeterProvider()
	prevMetrics := telemetry.Metrics
	t.Cleanup(func() {
		otel.SetMeterProvider(prevProvider)
		telemetry.Metrics = prevMetrics
	})

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)

	require.NoError(t, telemetry.InitBusinessMetrics())
	telemetry.Metrics.RecordRPCClientDuration(context.Background(), 25*time.Millisecond, "/tripgo.push.v1.PushService/SendPush", "Unavailable")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	var found bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "rpc.client.duration" {
				continue
			}
			h, ok := m.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			require.Len(t, h.DataPoints, 1)
			assert.Equal(t, uint64(1), h.DataPoints[0].Count)
			assert.InDelta(t, 0.025, h.DataPoints[0].Sum, 1e-6)
			found = true
		}
	}
	assert.True(t, found)
}

func TestRecordRPCServerDuration(t *testing.T) {
	prevProvider := otel.GetMeterProvider()
	prevMetrics := telemetry.Metrics
	t.Cleanup(func() {
		otel.SetMeterProvider(prevProvider)
		telemetry.Metrics = prevMetrics
	})

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)

	require.NoError(t, telemetry.InitBusinessMetrics())
	telemetry.Metrics.RecordRPCServerDuration(context.Background(), 40*time.Millisecond, "/tripgo.trip.v1.TripService/GetTrip", "OK")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	var found bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "rpc.server.duration" {
				continue
			}
			h, ok := m.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			require.Len(t, h.DataPoints, 1)
			assert.Equal(t, uint64(1), h.DataPoints[0].Count)
			assert.InDelta(t, 0.04, h.DataPoints[0].Sum, 1e-6)
			found = true
		}
	}
	assert.True(t, found)
}

func TestKafkaProducerMetrics(t *testing.T) {
	prevProvider := otel.GetMeterProvider()
	prevMetrics := telemetry.Metrics
	t.Cleanup(func() {
		otel.SetMeterProvider(prevProvider)
		telemetry.Metrics = prevMetrics
	})

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)

	require.NoError(t, telemetry.InitBusinessMetrics())
	telemetry.Metrics.RecordMessagingPublishDuration(context.Background(), 15*time.Millisecond, "trip.events.v1")
	telemetry.Metrics.IncEventsPublished(context.Background(), "trip.completed", "ok")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	var foundHist, foundCounter bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch m.Name {
			case "messaging.publish.duration":
				h, ok := m.Data.(metricdata.Histogram[float64])
				require.True(t, ok)
				require.Len(t, h.DataPoints, 1)
				assert.InDelta(t, 0.015, h.DataPoints[0].Sum, 1e-6)
				foundHist = true
			case "tripgo.events.published":
				s, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok)
				require.Len(t, s.DataPoints, 1)
				assert.Equal(t, int64(1), s.DataPoints[0].Value)
				foundCounter = true
			}
		}
	}
	assert.True(t, foundHist)
	assert.True(t, foundCounter)
}

func TestKafkaConsumerMetrics(t *testing.T) {
	prevProvider := otel.GetMeterProvider()
	prevMetrics := telemetry.Metrics
	t.Cleanup(func() {
		otel.SetMeterProvider(prevProvider)
		telemetry.Metrics = prevMetrics
	})

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)

	require.NoError(t, telemetry.InitBusinessMetrics())

	reg, err := telemetry.Metrics.RegisterConsumerLagGauge(func(_ context.Context) int64 { return 12 })
	require.NoError(t, err)
	t.Cleanup(func() {
		if reg != nil {
			_ = reg.Unregister()
		}
	})

	telemetry.Metrics.IncCommandsConsumed(context.Background(), "ok")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	var foundCounter, foundGauge bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch m.Name {
			case "tripgo.commands.consumed":
				s, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok)
				require.Len(t, s.DataPoints, 1)
				assert.Equal(t, int64(1), s.DataPoints[0].Value)
				foundCounter = true
			case "tripgo.consumer.lag":
				g, ok := m.Data.(metricdata.Gauge[int64])
				require.True(t, ok)
				require.Len(t, g.DataPoints, 1)
				assert.Equal(t, int64(12), g.DataPoints[0].Value)
				foundGauge = true
			}
		}
	}
	assert.True(t, foundCounter)
	assert.True(t, foundGauge)
}
