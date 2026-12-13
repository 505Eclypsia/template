package positions

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/505Eclypsia/template/internal/model"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type fakeTicker struct{ ch chan time.Time }

func newFakeTicker() *fakeTicker          { return &fakeTicker{ch: make(chan time.Time)} }
func (f *fakeTicker) C() <-chan time.Time { return f.ch }
func (f *fakeTicker) Stop()               {}
func (f *fakeTicker) tick(t *testing.T)   { t.Helper(); f.ch <- time.Now() }

type fakeMetrics struct {
	mu       sync.Mutex
	checks   map[string]int
	requests map[string]int
	rowsRead []int
}

func newFakeMetrics() *fakeMetrics {
	return &fakeMetrics{checks: map[string]int{}, requests: map[string]int{}}
}

func (m *fakeMetrics) IncStaleCheck(_ context.Context, result string) {
	m.mu.Lock()
	m.checks[result]++
	m.mu.Unlock()
}

func (m *fakeMetrics) IncPositionRequest(_ context.Context, result string) {
	m.mu.Lock()
	m.requests[result]++
	m.mu.Unlock()
}

func (m *fakeMetrics) RecordPositionRequestDuration(context.Context, time.Duration, string) {}

func (m *fakeMetrics) RecordStaleScanRowsRead(_ context.Context, rows int) {
	m.mu.Lock()
	m.rowsRead = append(m.rowsRead, rows)
	m.mu.Unlock()
}

func (m *fakeMetrics) check(result string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.checks[result]
}

func (m *fakeMetrics) request(result string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.requests[result]
}

func (m *fakeMetrics) scannedRowsRead() []int {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]int, len(m.rowsRead))
	copy(out, m.rowsRead)
	return out
}

func staleTrips(n int) []model.StaleTrip {
	base := time.Now().Add(-10 * time.Minute).UTC()
	trips := make([]model.StaleTrip, n)
	for i := range trips {
		trips[i] = model.StaleTrip{
			TripID:         uuid.New(),
			DriverID:       uuid.New(),
			LastActivityAt: base.Add(time.Duration(i) * time.Second),
		}
	}
	return trips
}

func newWorker(
	t *testing.T,
	cfg Config,
	repo tripRepository,
	p pusher,
	m *fakeMetrics,
) (*Worker, *fakeTicker) {
	t.Helper()
	ticker := newFakeTicker()
	w, err := New(cfg, repo, p, m, ticker, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	return w, ticker
}

func defaultCfg() Config {
	return Config{
		StaleAfter:     time.Minute,
		Workers:        2,
		QueueSize:      10,
		ScanBatchSize:  100,
		RequestTimeout: time.Second,
	}
}

func stopWithTimeout(t *testing.T, w *Worker) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, w.Stop(ctx))
}

func TestScan_AlreadyQueuedTripIsNotQueuedTwice(t *testing.T) {
	ctrl := gomock.NewController(t)
	trips := staleTrips(1)
	cfg := defaultCfg()

	repo := NewMocktripRepository(ctrl)
	repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), cfg.ScanBatchSize).Return(trips, nil).Times(2)
	p := NewMockpusher(ctrl)

	m := newFakeMetrics()
	w, _ := newWorker(t, cfg, repo, p, m)

	w.scan(context.Background())
	w.scan(context.Background())

	assert.Equal(t, 1, m.check(CheckQueued))
	assert.Equal(t, 1, m.check(CheckDuplicate))
	assert.Equal(t, 1, w.QueueSize())
}

func TestProcess_CancelBetweenEnqueueAndProcessSkipsPush(t *testing.T) {
	ctrl := gomock.NewController(t)
	trips := staleTrips(1)
	cfg := defaultCfg()

	repo := NewMocktripRepository(ctrl)
	repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), cfg.ScanBatchSize).Return(trips, nil).Times(1)
	p := NewMockpusher(ctrl)

	m := newFakeMetrics()
	w, _ := newWorker(t, cfg, repo, p, m)

	w.scan(context.Background())
	w.Cancel(trips[0].TripID)

	w.Start(context.Background())
	stopWithTimeout(t, w)

	assert.Equal(t, 0, m.request(RequestSuccess))
	assert.Equal(t, 0, m.request(RequestError))
	assert.Equal(t, 0, m.request(RequestDropped))
}

func TestProcess_CancelThenRequeueSendsOnlyOnce(t *testing.T) {
	ctrl := gomock.NewController(t)
	trips := staleTrips(1)
	cfg := Config{StaleAfter: time.Minute, Workers: 1, QueueSize: 10, ScanBatchSize: 100, RequestTimeout: time.Second}

	repo := NewMocktripRepository(ctrl)
	repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), cfg.ScanBatchSize).Return(trips, nil).Times(2)
	p := NewMockpusher(ctrl)
	p.EXPECT().RequestPosition(gomock.Any(), trips[0].DriverID, trips[0].TripID).Return(nil).Times(1)

	m := newFakeMetrics()
	w, _ := newWorker(t, cfg, repo, p, m)

	w.scan(context.Background())
	w.Cancel(trips[0].TripID)
	w.scan(context.Background())

	w.Start(context.Background())
	stopWithTimeout(t, w)

	assert.Equal(t, 1, m.request(RequestSuccess))
}

func TestScan_FullQueueDropsInsteadOfBlocking(t *testing.T) {
	ctrl := gomock.NewController(t)
	cfg := Config{StaleAfter: time.Minute, Workers: 1, QueueSize: 2, ScanBatchSize: 100, RequestTimeout: time.Second}

	repo := NewMocktripRepository(ctrl)
	repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), cfg.ScanBatchSize).Return(staleTrips(5), nil).Times(1)
	p := NewMockpusher(ctrl)

	m := newFakeMetrics()
	w, _ := newWorker(t, cfg, repo, p, m)

	done := make(chan struct{})
	go func() {
		w.scan(context.Background())
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("scan blocked on a full queue")
	}

	assert.Equal(t, 2, m.check(CheckQueued))
	assert.Equal(t, 3, m.check(CheckDropped))
	assert.Equal(t, 3, m.request(RequestDropped))
	assert.Equal(t, 2, w.QueueSize())
}

func TestScan_DroppedTripCanBeQueuedOnNextScan(t *testing.T) {
	ctrl := gomock.NewController(t)
	trips := staleTrips(2)
	cfg := Config{StaleAfter: time.Minute, Workers: 1, QueueSize: 1, ScanBatchSize: 100, RequestTimeout: time.Second}

	repo := NewMocktripRepository(ctrl)
	repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), cfg.ScanBatchSize).Return(trips, nil).Times(1)
	p := NewMockpusher(ctrl)
	p.EXPECT().RequestPosition(gomock.Any(), trips[0].DriverID, trips[0].TripID).Return(nil).Times(1)

	m := newFakeMetrics()
	w, _ := newWorker(t, cfg, repo, p, m)

	w.scan(context.Background())
	require.Equal(t, 1, m.check(CheckDropped))
	require.Equal(t, 1, m.request(RequestDropped))

	w.Start(context.Background())
	stopWithTimeout(t, w)

	w.mu.Lock()
	assert.Empty(t, w.pending)
	w.mu.Unlock()
}

func TestPool_ProcessesTasksWithFixedNumberOfWorkers(t *testing.T) {
	ctrl := gomock.NewController(t)
	const workers, tasks = 3, 9

	var inflight, maxInflight atomic.Int64
	entered := make(chan struct{}, tasks)
	release := make(chan struct{})

	cfg := Config{
		StaleAfter:     time.Minute,
		Workers:        workers,
		QueueSize:      tasks,
		ScanBatchSize:  100,
		RequestTimeout: 5 * time.Second,
	}

	repo := NewMocktripRepository(ctrl)
	repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), cfg.ScanBatchSize).Return(staleTrips(tasks), nil).Times(1)
	p := NewMockpusher(ctrl)
	p.EXPECT().RequestPosition(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, uuid.UUID, uuid.UUID) error {
			cur := inflight.Add(1)
			for {
				prev := maxInflight.Load()
				if cur <= prev || maxInflight.CompareAndSwap(prev, cur) {
					break
				}
			}
			entered <- struct{}{}
			<-release
			inflight.Add(-1)
			return nil
		},
	).Times(tasks)

	m := newFakeMetrics()
	w, _ := newWorker(t, cfg, repo, p, m)

	w.scan(context.Background())
	w.Start(context.Background())

	for i := 0; i < workers; i++ {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("workers did not pick up tasks")
		}
	}
	assert.Equal(t, int64(workers), w.ActiveWorkers())

	close(release)
	stopWithTimeout(t, w)

	assert.Equal(t, int64(workers), maxInflight.Load(), "одновременно работает ровно POSITION_WORKERS воркеров")
	assert.Equal(t, tasks, m.request(RequestSuccess))
	assert.Equal(t, int64(0), w.ActiveWorkers())
	assert.Equal(t, 0, w.QueueSize())
}

func TestStartStop_NoGoroutineLeaks(t *testing.T) {
	ctrl := gomock.NewController(t)
	cfg := defaultCfg()
	called := make(chan struct{}, 1)

	repo := NewMocktripRepository(ctrl)
	repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), cfg.ScanBatchSize).DoAndReturn(
		func(context.Context, time.Duration, *model.StaleTripCursor, int) ([]model.StaleTrip, error) {
			select {
			case called <- struct{}{}:
			default:
			}
			return staleTrips(3), nil
		},
	).AnyTimes()
	p := NewMockpusher(ctrl)
	p.EXPECT().RequestPosition(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	w, ticker := newWorker(t, cfg, repo, p, newFakeMetrics())

	ctx, cancel := context.WithCancel(context.Background())
	w.Start(ctx)

	ticker.tick(t)
	select {
	case <-called:
	case <-time.After(5 * time.Second):
		t.Fatal("scanner did not react to a tick")
	}

	cancel()
	stopWithTimeout(t, w)
}

func TestStop_WithoutStart(t *testing.T) {
	ctrl := gomock.NewController(t)
	w, _ := newWorker(t, defaultCfg(), NewMocktripRepository(ctrl), NewMockpusher(ctrl), newFakeMetrics())
	stopWithTimeout(t, w)
}

func TestProcess_PushErrorDoesNotKillWorker(t *testing.T) {
	ctrl := gomock.NewController(t)
	trips := staleTrips(2)
	var n atomic.Int64
	cfg := Config{StaleAfter: time.Minute, Workers: 1, QueueSize: 10, ScanBatchSize: 100, RequestTimeout: time.Second}

	repo := NewMocktripRepository(ctrl)
	repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), cfg.ScanBatchSize).Return(trips, nil).Times(1)
	p := NewMockpusher(ctrl)
	p.EXPECT().RequestPosition(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, uuid.UUID, uuid.UUID) error {
			if n.Add(1) == 1 {
				return errors.New("push service is down")
			}
			return nil
		},
	).Times(2)

	m := newFakeMetrics()
	w, _ := newWorker(t, cfg, repo, p, m)

	w.scan(context.Background())
	w.Start(context.Background())
	stopWithTimeout(t, w)

	assert.Equal(t, 1, m.request(RequestError))
	assert.Equal(t, 1, m.request(RequestSuccess))
}

func TestProcess_RequestHasTimeout(t *testing.T) {
	ctrl := gomock.NewController(t)
	cfg := defaultCfg()
	var hasDeadline atomic.Bool

	repo := NewMocktripRepository(ctrl)
	repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), cfg.ScanBatchSize).Return(staleTrips(1), nil).Times(1)
	p := NewMockpusher(ctrl)
	p.EXPECT().RequestPosition(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _, _ uuid.UUID) error {
			_, ok := ctx.Deadline()
			hasDeadline.Store(ok)
			return nil
		},
	).Times(1)

	w, _ := newWorker(t, cfg, repo, p, newFakeMetrics())

	w.scan(context.Background())
	w.Start(context.Background())
	stopWithTimeout(t, w)

	assert.True(t, hasDeadline.Load())
}

func TestStop_ShutdownTimeoutCancelsInFlightRequests(t *testing.T) {
	ctrl := gomock.NewController(t)
	entered := make(chan struct{})
	cfg := Config{StaleAfter: time.Minute, Workers: 1, QueueSize: 5, ScanBatchSize: 100, RequestTimeout: time.Hour}

	repo := NewMocktripRepository(ctrl)
	repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), cfg.ScanBatchSize).Return(staleTrips(1), nil).Times(1)
	p := NewMockpusher(ctrl)
	p.EXPECT().RequestPosition(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _, _ uuid.UUID) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		},
	).Times(1)

	w, _ := newWorker(t, cfg, repo, p, newFakeMetrics())

	w.scan(context.Background())
	w.Start(context.Background())
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := w.Stop(ctx)

	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestNew_InvalidConfig(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, err := New(Config{}, NewMocktripRepository(ctrl), NewMockpusher(ctrl), newFakeMetrics(), newFakeTicker(), slog.Default())
	require.Error(t, err)
}

func TestScan_BatchReadsAllInThreeBatches(t *testing.T) {
	ctrl := gomock.NewController(t)
	trips := staleTrips(250)
	cfg := Config{
		StaleAfter:     time.Minute,
		Workers:        1,
		QueueSize:      300,
		ScanBatchSize:  100,
		RequestTimeout: time.Second,
	}

	c1 := &model.StaleTripCursor{
		LastActivityAt: trips[99].LastActivityAt,
		TripID:         trips[99].TripID,
	}
	c2 := &model.StaleTripCursor{
		LastActivityAt: trips[199].LastActivityAt,
		TripID:         trips[199].TripID,
	}

	repo := NewMocktripRepository(ctrl)
	gomock.InOrder(
		repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), 100).Return(trips[:100], nil),
		repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, c1, 100).Return(trips[100:200], nil),
		repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, c2, 100).Return(trips[200:], nil),
	)

	m := newFakeMetrics()
	w, _ := newWorker(t, cfg, repo, NewMockpusher(ctrl), m)

	w.scan(context.Background())

	assert.Equal(t, 250, m.check(CheckQueued))
	assert.Equal(t, 0, m.check(CheckDropped))
	assert.Equal(t, 250, w.QueueSize())
	assert.Equal(t, []int{250}, m.scannedRowsRead())
}

func TestScan_BatchStopsAfterFirstDropAndResetsCursorOnNextTick(t *testing.T) {
	ctrl := gomock.NewController(t)
	trips := staleTrips(250)
	cfg := Config{
		StaleAfter:     time.Minute,
		Workers:        1,
		QueueSize:      50,
		ScanBatchSize:  100,
		RequestTimeout: time.Second,
	}

	repo := NewMocktripRepository(ctrl)
	gomock.InOrder(
		repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), 100).Return(trips[:100], nil),
		repo.EXPECT().ListStaleTripsBatch(gomock.Any(), cfg.StaleAfter, gomock.Nil(), 100).Return(trips[240:], nil),
	)

	m := newFakeMetrics()
	w, _ := newWorker(t, cfg, repo, NewMockpusher(ctrl), m)

	w.scan(context.Background())
	assert.Equal(t, 50, m.check(CheckQueued))
	assert.Equal(t, 50, m.check(CheckDropped))
	assert.Equal(t, 50, w.QueueSize())
	assert.Equal(t, []int{100}, m.scannedRowsRead())

	w.scan(context.Background())
	assert.Equal(t, []int{100, 10}, m.scannedRowsRead())
}
