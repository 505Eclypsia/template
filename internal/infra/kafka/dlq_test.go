package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	testDLQTopic  = "trip.commands.v1.dlq"
	testDLQReason = "invalid_json"
)

func TestDLQSender_SendToDLQ_Success(t *testing.T) {
	fakeClient := &fakeRecordProducer{}
	fakeMetrics := &fakeProducerMetrics{}

	dlq := newDLQSenderWithClient(fakeClient, testDLQTopic, time.Second, fakeMetrics)
	fixedNow := time.Date(2026, 8, 24, 12, 30, 0, 0, time.UTC)
	dlq.nowFn = func() time.Time { return fixedNow }

	src := &kgo.Record{
		Topic:     "trip.commands.v1",
		Partition: 2,
		Offset:    42,
		Key:       []byte("driver-key"),
		Value:     []byte(`{"bad":`),
		Headers: []kgo.RecordHeader{
			{Key: "content-type", Value: []byte("application/json")},
			{Key: "dlq.reason", Value: []byte("stale")},
		},
	}

	err := dlq.SendToDLQ(context.Background(), src, testDLQReason, errors.New("unexpected EOF"))
	require.NoError(t, err)

	require.Len(t, fakeClient.records, 1)
	rec := fakeClient.records[0]
	assert.Equal(t, testDLQTopic, rec.Topic)
	assert.Equal(t, src.Key, rec.Key)
	assert.Equal(t, src.Value, rec.Value)

	headers := make(map[string]string, len(rec.Headers))
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	assert.Equal(t, "application/json", headers["content-type"])
	assert.Equal(t, testDLQReason, headers["dlq.reason"])
	assert.Equal(t, "unexpected EOF", headers["dlq.error"])
	assert.Equal(t, "trip.commands.v1", headers["dlq.original_topic"])
	assert.Equal(t, "2", headers["dlq.original_partition"])
	assert.Equal(t, "42", headers["dlq.original_offset"])
	assert.Equal(t, "2026-08-24T12:30:00Z", headers["dlq.occurred_at"])
	assert.Equal(t, []string{testDLQTopic}, fakeMetrics.durations)
}

func TestDLQSender_SendToDLQ_ValidationAndError(t *testing.T) {
	var nilProd *Producer
	_, err := nilProd.NewDLQSender(testDLQTopic)
	require.Error(t, err)

	p := newProducerWithClient(&fakeRecordProducer{}, testTopic, time.Second, nil, nil)
	_, err = p.NewDLQSender("")
	require.Error(t, err)

	dlq, err := p.NewDLQSender(testDLQTopic)
	require.NoError(t, err)
	require.Error(t, dlq.SendToDLQ(context.Background(), nil, testDLQReason, nil))

	brokerErr := errors.New("dlq unavailable")
	dlqErr := newDLQSenderWithClient(&fakeRecordProducer{err: brokerErr}, testDLQTopic, time.Second, nil)
	err = dlqErr.SendToDLQ(context.Background(), &kgo.Record{Topic: "trip.commands.v1"}, testDLQReason, errors.New("bad"))
	require.ErrorIs(t, err, brokerErr)
}
