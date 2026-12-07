package kafka

import (
	"context"

	laravel "go.laravel.com"
	"go.laravel.com/event"
)

// The package dispatches these events through the application's event
// dispatcher, so listeners registered with laravel.Listen receive them, and
// eventtest records them. A listener's error is reported, and never fails the
// message or the consumer.

// PublishingMessage is dispatched before a message is serialized and queued
// on a producer.
type PublishingMessage struct {
	Message    *Message
	Connection string
}

// MessagePublished is dispatched once a message is queued on a producer. The
// producer delivers it in the background, and dispatches [MessageDelivered]
// or [MessageDeliveryFailed] once Kafka answers.
type MessagePublished struct {
	Message    *Message
	Connection string
}

// MessageDelivered is dispatched when Kafka acknowledges a published message.
type MessageDelivered struct {
	Topic      string
	Partition  int32
	Offset     int64
	Key        string
	MessageID  string
	Connection string
}

// MessageDeliveryFailed is dispatched when a published message can't be
// delivered, once the producer gave up retrying.
type MessageDeliveryFailed struct {
	Topic      string
	Partition  int32
	Key        string
	Payload    []byte
	Headers    map[string]string
	Err        error
	MessageID  string
	Connection string
}

// CouldNotPublishMessage is dispatched when flushing a producer fails, with
// messages still undelivered once the flush retries are used.
type CouldNotPublishMessage struct {
	Err        error
	Connection string
}

// KafkaErrorOccurred is dispatched when librdkafka reports an error that is
// not tied to a message, such as brokers that can't be reached. librdkafka
// recovers from most of them by itself.
type KafkaErrorOccurred struct {
	Err        error
	Connection string
	// Consumer is the consumer that reported the error, or nil when a
	// producer reported it.
	Consumer *Consumer
}

// StatisticsReported is dispatched with the statistics librdkafka emits every
// statistics.interval.ms, when that option is set.
type StatisticsReported struct {
	Statistics map[string]any
	Connection string
	// Consumer is the consumer that reported the statistics, or nil when a
	// producer reported them.
	Consumer *Consumer
}

// ConsumerStarting is dispatched when a consumer starts consuming.
type ConsumerStarting struct {
	Consumer *Consumer
}

// ConsumerStopped is dispatched when a consumer stops consuming, with the
// reason it stopped, and the error it returned, if any.
type ConsumerStopped struct {
	Consumer *Consumer
	Reason   StopReason
	Err      error
}

// StartedConsumingMessage is dispatched when a consumer reads a message,
// before deserializing it.
type StartedConsumingMessage struct {
	Message  *ConsumerMessage
	Consumer *Consumer
}

// MessageConsumed is dispatched once the handler handled a message.
type MessageConsumed struct {
	Message  *ConsumerMessage
	Consumer *Consumer
}

// RetryingMessage is dispatched before the handler is called again for a
// message that failed.
type RetryingMessage struct {
	Message  *ConsumerMessage
	Err      error
	Consumer *Consumer
}

// MessageFailed is dispatched when a message is handled as failed, once its
// retries are used, before it is sent to the dead letter queue, skipped, or
// stops the consumer.
type MessageFailed struct {
	Message  *ConsumerMessage
	Err      error
	Consumer *Consumer
}

// MessageSkipped is dispatched when a failed message is skipped, without a
// dead letter queue.
type MessageSkipped struct {
	Message  *ConsumerMessage
	Err      error
	Consumer *Consumer
}

// MessageSentToDLQ is dispatched when a failed message is sent to the dead
// letter queue, with the payload, key and headers it was sent with.
type MessageSentToDLQ struct {
	Message  *ConsumerMessage
	Err      error
	Topic    string
	Payload  []byte
	Key      string
	Headers  map[string]string
	Consumer *Consumer
}

// PartitionsAssigned is dispatched when partitions are assigned to a consumer
// on a rebalance.
type PartitionsAssigned struct {
	Consumer   *Consumer
	Partitions []TopicPartition
}

// PartitionsRevoked is dispatched when partitions are revoked from a consumer
// on a rebalance.
type PartitionsRevoked struct {
	Consumer   *Consumer
	Partitions []TopicPartition
}

// OffsetsCommitted is dispatched when librdkafka commits the offsets of a
// consumer.
type OffsetsCommitted struct {
	Consumer *Consumer
	Offsets  []TopicPartition
}

// OffsetCommitFailed is dispatched when librdkafka fails to commit the
// offsets of a consumer.
type OffsetCommitFailed struct {
	Consumer *Consumer
	Offsets  []TopicPartition
	Err      error
}

// dispatch dispatches an event of the package, reporting a listener's error
// instead of returning it.
func dispatch(ctx context.Context, e any) {
	if err := event.Dispatch(ctx, e); err != nil {
		laravel.Report(ctx, err)
	}
}
