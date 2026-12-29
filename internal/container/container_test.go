package container

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type fakeServer struct {
	err   error
	onEnd func()
}

func (f *fakeServer) Shutdown(_ context.Context) error {
	if f.onEnd != nil {
		f.onEnd()
	}
	return f.err
}

type fakeWorker struct {
	err   error
	onEnd func()
}

func (f *fakeWorker) Stop(_ context.Context) error {
	if f.onEnd != nil {
		f.onEnd()
	}
	return f.err
}

type fakeCloser struct {
	onClose func()
}

func (f *fakeCloser) Close() {
	if f.onClose != nil {
		f.onClose()
	}
}

func TestShutdownComponents_SuccessOrder(t *testing.T) {
	var mu sync.Mutex
	var order []string
	record := func(step string) {
		mu.Lock()
		order = append(order, step)
		mu.Unlock()
	}

	err := shutdownComponents(
		context.Background(),
		&fakeServer{onEnd: func() { record("http") }},
		&fakeServer{onEnd: func() { record("grpc") }},
		&fakeWorker{onEnd: func() { record("worker") }},
		&fakeWorker{onEnd: func() { record("kafka_consumer") }},
		&fakeCloser{onClose: func() { record("push") }},
		&fakeCloser{onClose: func() { record("kafka_producer") }},
		&fakeCloser{onClose: func() { record("pool") }},
		func(_ context.Context) error {
			record("telemetry")
			return nil
		},
	)
	require.NoError(t, err)
	assert.Equal(t, []string{"http", "grpc", "worker", "kafka_consumer", "push", "kafka_producer", "telemetry", "pool"}, order)
}

func TestShutdownComponents_ReturnsJoinedErrors(t *testing.T) {
	errHTTP := errors.New("http failed")
	errGRPC := errors.New("grpc failed")
	errWorker := errors.New("worker failed")
	errConsumer := errors.New("consumer failed")
	errTele := errors.New("tele failed")

	err := shutdownComponents(
		context.Background(),
		&fakeServer{err: errHTTP},
		&fakeServer{err: errGRPC},
		&fakeWorker{err: errWorker},
		&fakeWorker{err: errConsumer},
		&fakeCloser{},
		&fakeCloser{},
		&fakeCloser{},
		func(_ context.Context) error { return errTele },
	)
	require.ErrorIs(t, err, errHTTP)
	require.ErrorIs(t, err, errGRPC)
	require.ErrorIs(t, err, errWorker)
	require.ErrorIs(t, err, errConsumer)
	require.ErrorIs(t, err, errTele)
}

func TestShutdownComponents_BusyPoolRespectsDeadline(t *testing.T) {
	release := make(chan struct{})
	poolDone := make(chan struct{})
	t.Cleanup(func() {
		close(release)
		<-poolDone
	})

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := shutdownComponents(
		ctx,
		&fakeServer{},
		&fakeServer{},
		&fakeWorker{},
		&fakeWorker{},
		&fakeCloser{},
		&fakeCloser{},
		&fakeCloser{onClose: func() {
			defer close(poolDone)
			<-release
		}},
		func(_ context.Context) error { return nil },
	)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 500*time.Millisecond)
}
