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
}

// StatisticsReported is dispatched with the statistics librdkafka emits every
// statistics.interval.ms, when that option is set.
type StatisticsReported struct {
	Statistics map[string]any
	Connection string
}

// dispatch dispatches an event of the package, reporting a listener's error
// instead of returning it.
func dispatch(ctx context.Context, e any) {
	if err := event.Dispatch(ctx, e); err != nil {
		laravel.Report(ctx, err)
	}
}
