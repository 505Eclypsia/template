package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultWorkerQueueSize    = 64
	defaultCommitTimeout      = 5 * time.Second
	defaultLagQueryTimeout    = 2 * time.Second
	defaultPauseRetryInterval = time.Second
)

type recordHandler interface {
	Handle(ctx context.Context, rec *kgo.Record) error
}

type recordCommitter interface {
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
}

type partitionController interface {
	PauseFetchPartitions(topicPartitions map[string][]int32) map[string][]int32
	ResumeFetchPartitions(topicPartitions map[string][]int32)
	SetOffsets(setOffsets map[string]map[int32]kgo.EpochOffset)
}

type partitionWorker struct {
	ch       chan *kgo.Record
	stopCh   chan struct{}
	done     chan struct{}
	drain    atomic.Bool
	aborted  atomic.Bool
	stopOnce sync.Once
}

func (w *partitionWorker) closeStop() {
	w.stopOnce.Do(func() {
		close(w.stopCh)
	})
}

type pausedPartition struct {
	topic     string
	partition int32
	epoch     int32
	offset    int64
	resumeAt  time.Time
}

type ConsumerConfig struct {
	Brokers     []string
	Topic       string
	Group       string
	ResetOffset *kgo.Offset
}

type Consumer struct {
	client             *kgo.Client
	committer          recordCommitter
	controller         partitionController
	admin              *kadm.Client
	handler            recordHandler
	topic              string
	group              string
	logger             *slog.Logger
	pauseRetryInterval time.Duration

	mu       sync.Mutex
	started  bool
	workCtx  context.Context
	workers  map[string]*partitionWorker
	paused   map[string]pausedPartition
	closed   atomic.Bool
	stopping atomic.Bool

	assignedOnce sync.Once
	assignedCh   chan struct{}
	resumeWake   chan struct{}

	pollCancel context.CancelFunc
	workCancel context.CancelFunc
	pollWG     sync.WaitGroup
	workersWG  sync.WaitGroup
}

func NewConsumer(cfg ConsumerConfig, handler recordHandler, logger *slog.Logger) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka brokers must not be empty")
	}
	if cfg.Topic == "" {
		return nil, errors.New("trip commands topic must not be empty")
	}
	if cfg.Group == "" {
		return nil, errors.New("consumer group must not be empty")
	}
	if handler == nil {
		return nil, errors.New("record handler must not be nil")
	}
	if logger == nil {
		logger = slog.Default()
	}

	c := &Consumer{
		handler:            handler,
		topic:              cfg.Topic,
		group:              cfg.Group,
		logger:             logger.With("topic", cfg.Topic, "group", cfg.Group),
		pauseRetryInterval: defaultPauseRetryInterval,
		workers:            make(map[string]*partitionWorker),
		paused:             make(map[string]pausedPartition),
		assignedCh:         make(chan struct{}),
		resumeWake:         make(chan struct{}, 1),
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(c.onPartitionsAssigned),
		kgo.OnPartitionsRevoked(c.onPartitionsRevoked),
		kgo.OnPartitionsLost(c.onPartitionsRevoked),
	}
	if cfg.ResetOffset != nil {
		opts = append(opts, kgo.ConsumeResetOffset(*cfg.ResetOffset))
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer client: %w", err)
	}

	c.client = client
	c.committer = client
	c.controller = client
	c.admin = kadm.NewClient(client)
	return c, nil
}

func newConsumerForTest(committer recordCommitter, handler recordHandler) *Consumer {
	return &Consumer{
		committer:          committer,
		handler:            handler,
		topic:              "trip.commands.v1",
		group:              "trip-service",
		logger:             slog.New(slog.DiscardHandler),
		pauseRetryInterval: defaultPauseRetryInterval,
		workers:            make(map[string]*partitionWorker),
		paused:             make(map[string]pausedPartition),
		assignedCh:         make(chan struct{}),
		resumeWake:         make(chan struct{}, 1),
	}
}

func (c *Consumer) Start(ctx context.Context) {
	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return
	}
	c.started = true
	pollCtx, pollCancel := context.WithCancel(ctx)
	workCtx, workCancel := context.WithCancel(context.WithoutCancel(ctx))
	c.workCtx = workCtx
	c.pollCancel = pollCancel
	c.workCancel = workCancel
	c.mu.Unlock()

	c.pollWG.Add(2)
	go c.runPollLoop(pollCtx)
	go c.runResumeLoop(pollCtx)

	c.logger.Info("kafka consumer started")
}

func (c *Consumer) Stop(ctx context.Context) error {
	c.mu.Lock()
	started := c.started
	c.mu.Unlock()
	if !started {
		c.closed.Store(true)
		if c.client != nil {
			c.client.Close()
		}
		return nil
	}

	c.stopping.Store(true)
	c.pollCancel()
	c.pollWG.Wait()

	c.closeAllWorkerChannels()

	done := make(chan struct{})
	go func() {
		c.workersWG.Wait()
		close(done)
	}()

	var stopErr error
	select {
	case <-done:
		c.workCancel()
		c.logger.Info("kafka consumer stopped")
	case <-ctx.Done():
		c.workCancel()
		<-done
		c.logger.Warn("kafka consumer stopped with unfinished message", "error", ctx.Err())
		stopErr = fmt.Errorf("kafka consumer stopped before workers drained: %w", ctx.Err())
	}

	c.closed.Store(true)
	if c.client != nil {
		c.client.Close()
	}
	return stopErr
}

func (c *Consumer) Lag(ctx context.Context) int64 {
	if c == nil || c.closed.Load() || c.admin == nil {
		return 0
	}

	lagCtx, cancel := context.WithTimeout(ctx, defaultLagQueryTimeout)
	defer cancel()

	lags, err := c.admin.Lag(lagCtx, c.group)
	if err != nil {
		return 0
	}

	var total int64
	lags.Each(func(dlag kadm.DescribedGroupLag) {
		if dlag.Error() != nil {
			return
		}
		for _, partLag := range dlag.Lag[c.topic] {
			if partLag.Lag > 0 {
				total += partLag.Lag
			}
		}
	})
	return total
}

func (c *Consumer) runPollLoop(pollCtx context.Context) {
	defer c.pollWG.Done()

	for {
		fetches := c.client.PollFetches(pollCtx)
		if fetches.IsClientClosed() || pollCtx.Err() != nil {
			c.client.AllowRebalance()
			return
		}

		fetches.EachError(func(t string, p int32, err error) {
			if errors.Is(err, context.Canceled) {
				return
			}
			c.logger.ErrorContext(pollCtx, "kafka fetch error",
				"fetch_topic", t,
				"partition", p,
				"error", err,
			)
		})

		fetches.EachRecord(func(rec *kgo.Record) {
			if pollCtx.Err() != nil {
				return
			}
			c.dispatchRecord(pollCtx, rec)
		})
		c.client.AllowRebalance()
	}
}

func (c *Consumer) runResumeLoop(pollCtx context.Context) {
	defer c.pollWG.Done()

	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	for {
		wait := c.resumeExpiredPartitions(time.Now())
		var timerCh <-chan time.Time
		if wait > 0 {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(wait)
			timerCh = timer.C
		}

		select {
		case <-pollCtx.Done():
			return
		case <-c.resumeWake:
		case <-timerCh:
		}
	}
}

func (c *Consumer) resumeExpiredPartitions(now time.Time) time.Duration {
	var toResume []pausedPartition
	var nextWait time.Duration

	c.mu.Lock()
	for tp, p := range c.paused {
		if !now.Before(p.resumeAt) {
			delete(c.paused, tp)
			toResume = append(toResume, p)
			continue
		}
		wait := p.resumeAt.Sub(now)
		if nextWait == 0 || wait < nextWait {
			nextWait = wait
		}
	}
	c.mu.Unlock()

	if c.controller != nil && len(toResume) > 0 && !c.stopping.Load() {
		offsets := make(map[string]map[int32]kgo.EpochOffset, len(toResume))
		parts := make(map[string][]int32, len(toResume))
		for _, p := range toResume {
			if offsets[p.topic] == nil {
				offsets[p.topic] = make(map[int32]kgo.EpochOffset)
			}
			offsets[p.topic][p.partition] = kgo.EpochOffset{
				Epoch:  p.epoch,
				Offset: p.offset,
			}
			parts[p.topic] = append(parts[p.topic], p.partition)
		}
		c.controller.SetOffsets(offsets)
		c.controller.ResumeFetchPartitions(parts)
	}

	return nextWait
}

func (c *Consumer) onPartitionsAssigned(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
	if c.stopping.Load() {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	workCtx := c.workCtx
	if workCtx == nil {
		workCtx = context.Background()
	}

	var count int
	for topic, partitions := range assigned {
		for _, part := range partitions {
			count++
			tp := partitionKey(topic, part)
			if _, exists := c.workers[tp]; exists {
				continue
			}
			c.startWorkerLocked(workCtx, tp)
		}
	}

	if count > 0 {
		c.assignedOnce.Do(func() {
			close(c.assignedCh)
		})
	}
}

func (c *Consumer) onPartitionsRevoked(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	var toStop []*partitionWorker
	var toResume map[string][]int32

	c.mu.Lock()
	for topic, partitions := range revoked {
		for _, part := range partitions {
			tp := partitionKey(topic, part)
			if _, paused := c.paused[tp]; paused {
				delete(c.paused, tp)
				if toResume == nil {
					toResume = make(map[string][]int32)
				}
				toResume[topic] = append(toResume[topic], part)
			}
			if w, exists := c.workers[tp]; exists {
				delete(c.workers, tp)
				toStop = append(toStop, w)
			}
		}
	}
	c.mu.Unlock()

	for _, w := range toStop {
		w.drain.Store(true)
		w.closeStop()
	}
	for _, w := range toStop {
		<-w.done
	}
	if c.controller != nil && len(toResume) > 0 {
		c.controller.ResumeFetchPartitions(toResume)
	}
}

func (c *Consumer) dispatchRecord(ctx context.Context, rec *kgo.Record) {
	tp := partitionKey(rec.Topic, rec.Partition)

	c.mu.Lock()
	if _, paused := c.paused[tp]; paused {
		c.mu.Unlock()
		return
	}
	w, exists := c.workers[tp]
	if !exists && !c.stopping.Load() {
		workCtx := c.workCtx
		if workCtx == nil {
			workCtx = context.Background()
		}
		w = c.startWorkerLocked(workCtx, tp)
	}
	c.mu.Unlock()

	if w == nil {
		return
	}

	select {
	case w.ch <- rec:
	case <-w.stopCh:
	case <-ctx.Done():
	}
}

func (c *Consumer) startWorkerLocked(workCtx context.Context, tp string) *partitionWorker {
	w := &partitionWorker{
		ch:     make(chan *kgo.Record, defaultWorkerQueueSize),
		stopCh: make(chan struct{}),
		done:   make(chan struct{}),
	}
	c.workers[tp] = w
	c.workersWG.Add(1)
	go c.runPartitionWorker(workCtx, w)
	return w
}

func partitionKey(topic string, partition int32) string {
	return fmt.Sprintf("%s:%d", topic, partition)
}

func (c *Consumer) runPartitionWorker(workCtx context.Context, w *partitionWorker) {
	defer c.workersWG.Done()
	defer close(w.done)

	for {
		select {
		case <-w.stopCh:
			if w.drain.Load() && !w.aborted.Load() && !c.stopping.Load() {
				c.drainWorker(workCtx, w)
			}
			return
		case rec := <-w.ch:
			if !c.processRecord(workCtx, w, rec) {
				return
			}
		}
	}
}

func (c *Consumer) drainWorker(workCtx context.Context, w *partitionWorker) {
	for {
		select {
		case rec := <-w.ch:
			if !c.processRecord(workCtx, w, rec) {
				return
			}
		default:
			return
		}
	}
}

func (c *Consumer) processRecord(workCtx context.Context, w *partitionWorker, rec *kgo.Record) bool {
	if c.stopping.Load() {
		return false
	}

	if err := c.handler.Handle(workCtx, rec); err != nil {
		c.logger.ErrorContext(workCtx, "handle kafka record",
			"partition", rec.Partition,
			"offset", rec.Offset,
			"error", err,
		)
		if !c.stopping.Load() && workCtx.Err() == nil {
			c.failPartition(w, rec)
		}
		return false
	}

	if c.committer != nil {
		commitCtx, cancel := context.WithTimeout(workCtx, defaultCommitTimeout)
		if err := c.committer.CommitRecords(commitCtx, rec); err != nil {
			c.logger.ErrorContext(workCtx, "commit kafka record offset",
				"partition", rec.Partition,
				"offset", rec.Offset,
				"error", err,
			)
		}
		cancel()
	}

	return true
}

func (c *Consumer) failPartition(w *partitionWorker, rec *kgo.Record) {
	tp := partitionKey(rec.Topic, rec.Partition)

	w.aborted.Store(true)
	w.closeStop()

	c.mu.Lock()
	if cur, exists := c.workers[tp]; exists && cur == w {
		delete(c.workers, tp)
	}
	if !c.stopping.Load() {
		c.paused[tp] = pausedPartition{
			topic:     rec.Topic,
			partition: rec.Partition,
			epoch:     rec.LeaderEpoch,
			offset:    rec.Offset,
			resumeAt:  time.Now().Add(c.pauseRetryInterval),
		}
	}
	c.mu.Unlock()

	if c.controller != nil {
		c.controller.PauseFetchPartitions(map[string][]int32{rec.Topic: {rec.Partition}})
		c.controller.SetOffsets(map[string]map[int32]kgo.EpochOffset{
			rec.Topic: {
				rec.Partition: {
					Epoch:  rec.LeaderEpoch,
					Offset: rec.Offset,
				},
			},
		})
	}

	select {
	case c.resumeWake <- struct{}{}:
	default:
	}
}

func (c *Consumer) closeAllWorkerChannels() {
	c.mu.Lock()
	toClose := make([]*partitionWorker, 0, len(c.workers))
	for tp, w := range c.workers {
		delete(c.workers, tp)
		toClose = append(toClose, w)
	}
	c.mu.Unlock()

	for _, w := range toClose {
		w.closeStop()
	}
}
