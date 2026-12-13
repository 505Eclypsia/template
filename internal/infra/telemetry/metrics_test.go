package telemetry_test

import (
	"context"
	"sync/atomic"
	"testing"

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

func TestRecordStaleScanRowsRead(t *testing.T) {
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

	telemetry.Metrics.RecordStaleScanRowsRead(context.Background(), 250)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	var found bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "tripgo.stale_checks.rows_read" {
				continue
			}
			hist, ok := m.Data.(metricdata.Histogram[int64])
			require.True(t, ok)
			require.Len(t, hist.DataPoints, 1)
			assert.Equal(t, uint64(1), hist.DataPoints[0].Count)
			assert.Equal(t, int64(250), hist.DataPoints[0].Sum)
			found = true
		}
	}
	assert.True(t, found)
}
