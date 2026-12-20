package kafka

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

const testCommandsTopic = "trip.commands.v1"

type fakeCommitter struct {
	mu      sync.Mutex
	records []*kgo.Record
}

func (f *fakeCommitter) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records = append(f.records, rs...)
	return nil
}

func (f *fakeCommitter) committedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.records)
}

func (f *fakeCommitter) offsetsForPartition(p int32) []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []int64
	for _, r := range f.records {
		if r.Partition == p {
			out = append(out, r.Offset)
		}
	}
	return out
}

type funcHandler func(ctx context.Context, rec *kgo.Record) error

func (f funcHandler) Handle(ctx context.Context, rec *kgo.Record) error {
	return f(ctx, rec)
}

func TestNewConsumer_Validation(t *testing.T) {
	h := funcHandler(func(context.Context, *kgo.Record) error { return nil })
	brokers := []string{testBroker}
	group := "trip-service"

	c, err := NewConsumer(ConsumerConfig{Topic: testCommandsTopic, Group: group}, h, nil)
	require.Error(t, err)
	assert.Nil(t, c)

	c, err = NewConsumer(ConsumerConfig{Brokers: brokers, Group: group}, h, nil)
	require.Error(t, err)
	assert.Nil(t, c)

	c, err = NewConsumer(ConsumerConfig{Brokers: brokers, Topic: testCommandsTopic}, h, nil)
	require.Error(t, err)
	assert.Nil(t, c)

	c, err = NewConsumer(ConsumerConfig{Brokers: brokers, Topic: testCommandsTopic, Group: group}, nil, nil)
	require.Error(t, err)
	assert.Nil(t, c)
}

func TestConsumer_PerPartitionConcurrencyAndSamePartitionOrder(t *testing.T) {
	committer := &fakeCommitter{}

	p0Started := make(chan struct{})
	p0Release := make(chan struct{})
	p1Done := make(chan struct{})

	var mu sync.Mutex
	var p0Order []int64

	h := funcHandler(func(_ context.Context, rec *kgo.Record) error {
		switch rec.Partition {
		case 0:
			if rec.Offset == 0 {
				close(p0Started)
				<-p0Release
			}
			mu.Lock()
			p0Order = append(p0Order, rec.Offset)
			mu.Unlock()
		case 1:
			close(p1Done)
		}
		return nil
	})

	c := newConsumerForTest(committer, h)
	c.workCtx = context.Background()

	c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{
		testCommandsTopic: {0, 1},
	})

	c.dispatchRecord(context.Background(), &kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 0})
	<-p0Started
	c.dispatchRecord(context.Background(), &kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 1})
	c.dispatchRecord(context.Background(), &kgo.Record{Topic: testCommandsTopic, Partition: 1, Offset: 0})

	select {
	case <-p1Done:
	case <-time.After(time.Second):
		t.Fatal("partition 1 should process concurrently while partition 0 is blocked")
	}

	mu.Lock()
	assert.Empty(t, p0Order)
	mu.Unlock()

	close(p0Release)

	c.onPartitionsRevoked(context.Background(), nil, map[string][]int32{
		testCommandsTopic: {0, 1},
	})

	mu.Lock()
	assert.Equal(t, []int64{0, 1}, p0Order)
	mu.Unlock()
	assert.Equal(t, []int64{0, 1}, committer.offsetsForPartition(0))
	assert.Equal(t, []int64{0}, committer.offsetsForPartition(1))
}

type fakeController struct {
	mu      sync.Mutex
	paused  []map[string][]int32
	resumed []map[string][]int32
	offsets []map[string]map[int32]kgo.EpochOffset
}

func (f *fakeController) PauseFetchPartitions(tp map[string][]int32) map[string][]int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.paused = append(f.paused, tp)
	return tp
}

func (f *fakeController) ResumeFetchPartitions(tp map[string][]int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resumed = append(f.resumed, tp)
}

func (f *fakeController) SetOffsets(offsets map[string]map[int32]kgo.EpochOffset) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.offsets = append(f.offsets, offsets)
}

func (f *fakeController) snapshot() (int, int, []map[string]map[int32]kgo.EpochOffset) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]map[string]map[int32]kgo.EpochOffset, len(f.offsets))
	copy(out, f.offsets)
	return len(f.paused), len(f.resumed), out
}

func TestConsumer_HandlerErrorPausesAndResumesPartitionWithoutSkippingOffset(t *testing.T) {
	committer := &fakeCommitter{}
	ctrl := &fakeController{}

	p0Failed := make(chan struct{})
	p1Done := make(chan struct{})

	var mu sync.Mutex
	failP0 := true

	h := funcHandler(func(_ context.Context, rec *kgo.Record) error {
		if rec.Partition == 0 && rec.Offset == 0 {
			mu.Lock()
			shouldFail := failP0
			mu.Unlock()
			if shouldFail {
				close(p0Failed)
				return errors.New("dlq unavailable")
			}
		}
		if rec.Partition == 1 && rec.Offset == 0 {
			close(p1Done)
		}
		return nil
	})

	c := newConsumerForTest(committer, h)
	c.controller = ctrl
	c.pauseRetryInterval = 20 * time.Millisecond
	c.workCtx = context.Background()

	c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{
		testCommandsTopic: {0, 1},
	})

	c.dispatchRecord(context.Background(), &kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 0, LeaderEpoch: 3})
	c.dispatchRecord(context.Background(), &kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 1, LeaderEpoch: 3})
	c.dispatchRecord(context.Background(), &kgo.Record{Topic: testCommandsTopic, Partition: 1, Offset: 0})

	<-p0Failed
	<-p1Done

	var setCalls []map[string]map[int32]kgo.EpochOffset
	require.Eventually(t, func() bool {
		var paused int
		paused, _, setCalls = ctrl.snapshot()
		return paused == 1 && len(setCalls) == 1
	}, time.Second, 5*time.Millisecond)

	// Partition 1 keeps committing while partition 0 does not skip offset 0.
	assert.Empty(t, committer.offsetsForPartition(0))
	assert.Equal(t, []int64{0}, committer.offsetsForPartition(1))

	assert.Equal(t, kgo.EpochOffset{Epoch: 3, Offset: 0}, setCalls[0][testCommandsTopic][0])

	mu.Lock()
	failP0 = false
	mu.Unlock()

	require.Eventually(t, func() bool {
		c.resumeExpiredPartitions(time.Now())
		_, resumed, _ := ctrl.snapshot()
		return resumed == 1
	}, time.Second, 5*time.Millisecond)

	c.dispatchRecord(context.Background(), &kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 0, LeaderEpoch: 3})
	c.dispatchRecord(context.Background(), &kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 1, LeaderEpoch: 3})

	c.onPartitionsRevoked(context.Background(), nil, map[string][]int32{
		testCommandsTopic: {0, 1},
	})

	assert.Equal(t, []int64{0, 1}, committer.offsetsForPartition(0))
	assert.Equal(t, []int64{0}, committer.offsetsForPartition(1))
}

func TestConsumer_ConcurrentDispatchAndRevokeDoesNotPanic(t *testing.T) {
	committer := &fakeCommitter{}
	h := funcHandler(func(context.Context, *kgo.Record) error { return nil })

	c := newConsumerForTest(committer, h)
	c.workCtx = context.Background()

	require.NotPanics(t, func() {
		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			for i := range 200 {
				c.dispatchRecord(context.Background(), &kgo.Record{
					Topic:     testCommandsTopic,
					Partition: 0,
					Offset:    int64(i),
				})
			}
		}()

		go func() {
			defer wg.Done()
			for range 50 {
				c.onPartitionsRevoked(context.Background(), nil, map[string][]int32{
					testCommandsTopic: {0},
				})
				time.Sleep(time.Millisecond)
			}
		}()

		wg.Wait()
		c.onPartitionsRevoked(context.Background(), nil, map[string][]int32{
			testCommandsTopic: {0},
		})
	})

	c.mu.Lock()
	assert.Empty(t, c.workers)
	c.mu.Unlock()
}

func TestConsumer_GracefulStopFinishesInFlightAndSkipsQueued(t *testing.T) {
	committer := &fakeCommitter{}

	inFlightStarted := make(chan struct{})
	inFlightRelease := make(chan struct{})

	var mu sync.Mutex
	var processed []int64

	h := funcHandler(func(_ context.Context, rec *kgo.Record) error {
		if rec.Offset == 0 {
			close(inFlightStarted)
			<-inFlightRelease
		}
		mu.Lock()
		processed = append(processed, rec.Offset)
		mu.Unlock()
		return nil
	})

	c := newConsumerForTest(committer, h)
	workCtx, workCancel := context.WithCancel(context.Background())
	_, pollCancel := context.WithCancel(context.Background())
	c.started = true
	c.workCtx = workCtx
	c.workCancel = workCancel
	c.pollCancel = pollCancel

	c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{
		testCommandsTopic: {0},
	})
	c.dispatchRecord(context.Background(), &kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 0})
	<-inFlightStarted
	c.dispatchRecord(context.Background(), &kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 1})

	stopDone := make(chan error, 1)
	go func() {
		stopDone <- c.Stop(context.Background())
	}()

	select {
	case err := <-stopDone:
		t.Fatalf("stop returned before in-flight message finished: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	close(inFlightRelease)
	require.NoError(t, <-stopDone)

	mu.Lock()
	assert.Equal(t, []int64{0}, processed)
	mu.Unlock()
	assert.Equal(t, 1, committer.committedCount())
}
