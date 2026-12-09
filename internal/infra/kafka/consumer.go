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
	defaultWorkerQueueSize = 64
	defaultCommitTimeout   = 5 * time.Second
	defaultLagQueryTimeout = 2 * time.Second
)

type recordHandler interface {
	Handle(ctx context.Context, rec *kgo.Record) error
}

type recordCommitter interface {
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
}

type partitionWorker struct {
	ch   chan *kgo.Record
	done chan struct{}
}

type ConsumerConfig struct {
	Brokers     []string
	Topic       string
	Group       string
	ResetOffset *kgo.Offset
}

type Consumer struct {
	client    *kgo.Client
	committer recordCommitter
	admin     *kadm.Client
	handler   recordHandler
	topic     string
	group     string
	logger    *slog.Logger

	mu       sync.Mutex
	started  bool
	workCtx  context.Context
	workers  map[string]*partitionWorker
	closed   atomic.Bool
	stopping atomic.Bool

	assignedOnce sync.Once
	assignedCh   chan struct{}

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
		handler:    handler,
		topic:      cfg.Topic,
		group:      cfg.Group,
		logger:     logger.With("topic", cfg.Topic, "group", cfg.Group),
		workers:    make(map[string]*partitionWorker),
		assignedCh: make(chan struct{}),
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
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
	c.admin = kadm.NewClient(client)
	return c, nil
}

func newConsumerForTest(committer recordCommitter, handler recordHandler) *Consumer {
	return &Consumer{
		committer:  committer,
		handler:    handler,
		topic:      "trip.commands.v1",
		group:      "trip-service",
		logger:     slog.New(slog.DiscardHandler),
		workers:    make(map[string]*partitionWorker),
		assignedCh: make(chan struct{}),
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

	c.pollWG.Add(1)
	go c.runPollLoop(pollCtx)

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
	}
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

	c.mu.Lock()
	for topic, partitions := range revoked {
		for _, part := range partitions {
			tp := partitionKey(topic, part)
			if w, exists := c.workers[tp]; exists {
				delete(c.workers, tp)
				toStop = append(toStop, w)
			}
		}
	}
	c.mu.Unlock()

	for _, w := range toStop {
		close(w.ch)
	}
	for _, w := range toStop {
		<-w.done
	}
}

func (c *Consumer) dispatchRecord(ctx context.Context, rec *kgo.Record) {
	tp := partitionKey(rec.Topic, rec.Partition)

	c.mu.Lock()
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
	case <-ctx.Done():
	}
}

func (c *Consumer) startWorkerLocked(workCtx context.Context, tp string) *partitionWorker {
	w := &partitionWorker{
		ch:   make(chan *kgo.Record, defaultWorkerQueueSize),
		done: make(chan struct{}),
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

	for rec := range w.ch {
		if c.stopping.Load() {
			return
		}

		if err := c.handler.Handle(workCtx, rec); err != nil {
			c.logger.ErrorContext(workCtx, "handle kafka record",
				"partition", rec.Partition,
				"offset", rec.Offset,
				"error", err,
			)
			continue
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
		close(w.ch)
	}
}
