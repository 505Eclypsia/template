package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const dlqHeaderPrefix = "dlq."

type DLQSender struct {
	client         recordProducer
	topic          string
	publishTimeout time.Duration
	metrics        producerMetrics
	nowFn          func() time.Time
}

func (p *Producer) NewDLQSender(topic string) (*DLQSender, error) {
	if p == nil || p.client == nil {
		return nil, errors.New("kafka producer must not be nil")
	}
	if topic == "" {
		return nil, errors.New("dlq topic must not be empty")
	}
	return newDLQSenderWithClient(p.client, topic, p.publishTimeout, p.metrics), nil
}

func newDLQSenderWithClient(
	client recordProducer,
	topic string,
	publishTimeout time.Duration,
	metrics producerMetrics,
) *DLQSender {
	return &DLQSender{
		client:         client,
		topic:          topic,
		publishTimeout: publishTimeout,
		metrics:        metrics,
		nowFn:          time.Now,
	}
}

func (s *DLQSender) SendToDLQ(ctx context.Context, src *kgo.Record, reason string, cause error) error {
	if src == nil {
		return errors.New("source record must not be nil")
	}

	errMsg := ""
	if cause != nil {
		errMsg = cause.Error()
	}

	headers := make([]kgo.RecordHeader, 0, len(src.Headers)+6)
	for _, h := range src.Headers {
		if strings.HasPrefix(h.Key, dlqHeaderPrefix) {
			continue
		}
		headers = append(headers, h)
	}

	headers = append(headers,
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(errMsg)},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(src.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(src.Partition), 10))},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(src.Offset, 10))},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(s.nowFn().UTC().Format(time.RFC3339))},
	)

	pubCtx, cancel := context.WithTimeout(ctx, s.publishTimeout)
	defer cancel()

	dlqRecord := &kgo.Record{
		Topic:   s.topic,
		Key:     src.Key,
		Value:   src.Value,
		Headers: headers,
	}

	start := time.Now()
	err := s.client.ProduceSync(pubCtx, dlqRecord).FirstErr()
	elapsed := time.Since(start)

	if s.metrics != nil {
		s.metrics.RecordMessagingPublishDuration(ctx, elapsed, s.topic)
	}
	if err != nil {
		return fmt.Errorf("produce dlq record: %w", err)
	}
	return nil
}
