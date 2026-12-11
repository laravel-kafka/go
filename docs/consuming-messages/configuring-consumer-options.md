---
title: Configuring consumer options
weight: 6
---

The consumer builder, returned by `kafka.NewConsumer()`, offers the following configuration options. Options shared by every consumer of a Kafka cluster belong in the [connection configuration](/advanced-usage/connections) instead.

### Configuring a dead letter queue

In kafka, a Dead Letter Queue (or DLQ), is a simple kafka topic in the kafka cluster which acts as the destination for messages that were not able to make it to the desired destination due to some error.

To create a `dlq` in this package, you can use the `WithDLQ` method. The dead letter queue is named after the first topic you are consuming, adding the `-dlq` suffix to the topic name. To choose its name, use the `WithDLQTopic` method instead. A blank topic, empty or made only of spaces, makes `Build` return an error.

Failed messages are published to the dead letter queue with the producer options of the consumer connection, and the consumer waits until Kafka acknowledges them. If the dead letter queue can't be reached, the consumer stops without committing the offset of the message, so it is not lost.

Without a dead letter queue, the consumer stops when a message fails, without committing its offset. See [handling failed messages](/consuming-messages/handling-failed-messages) for the available options.

```go
consumer := kafka.NewConsumer().Subscribe("topic").WithDLQ()

// Or, specifying the dlq topic name:
consumer = kafka.NewConsumer().Subscribe("topic").WithDLQTopic("your-dlq-topic-name")
```

When your message is sent to the dead letter queue, we will add three header keys containing information about what happened to that message:

- `kafka_throwable_message`: The error message
- `kafka_throwable_code`: The librdkafka error code of the error, or `0` for other errors
- `kafka_throwable_class_name`: The type of the error, such as `*orders.ProcessingError`

#### Adding context metadata to dead letter queue

Sometimes you need additional information (context) in dead letter queue messages. To enrich the headers of a DLQ message with custom metadata (e.g. IDs, correlation keys, retry info), return an error that implements the `kafka.DLQHeaders` interface, which has a `DLQHeaders() map[string]string` method. The error is found even when it is wrapped, with `fmt.Errorf` and `%w` for instance.

The consumer will merge into the message headers:

- Original message headers (if any)
- Error headers as defined above:
  - `kafka_throwable_message`
  - `kafka_throwable_code`
  - `kafka_throwable_class_name`
- The headers of any `kafka.DLQHeaders` error.

Example custom error:

```go
type OrderProcessingError struct {
	OrderID string
	UserID  string
}

func (e OrderProcessingError) Error() string {
	return "Order processing failed"
}

func (e OrderProcessingError) DLQHeaders() map[string]string {
	return map[string]string{
		"x-order-id":    e.OrderID,
		"x-user-id":     e.UserID,
		"x-retry-count": "3",
	}
}
```

Using it inside a consumer handler:

```go
consumer, err := kafka.NewConsumer().
	Subscribe("orders").
	WithDLQ(). // DLQ topic will default to "orders-dlq"
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		body := message.Body.(map[string]any)

		// Simulate failure
		return OrderProcessingError{
			OrderID: fmt.Sprint(body["order_id"]),
			UserID:  fmt.Sprint(body["user_id"]),
		}
	}).
	Build(ctx)
if err != nil {
	return err
}

return consumer.Consume(ctx)
```

Resulting DLQ headers (example):

```go
map[string]string{
	"kafka_throwable_message":    "Order processing failed",
	"kafka_throwable_code":       "0",
	"kafka_throwable_class_name": "consumers.OrderProcessingError",
	"x-order-id":                 "42",
	"x-user-id":                  "7",
	"x-retry-count":              "3",
}
```

<x-docs.tip title="Hot tip!">
Headers with an empty name are ignored. Any headers on the original message are preserved unless overwritten.
</x-docs.tip>

### Commit modes: Auto vs Manual

The package supports two commit modes for controlling when message offsets are committed to Kafka. Both deliver every message at least once, since failed messages are never committed unless they are sent to a dead letter queue or skipped on purpose.

#### Auto Commit (Default)

With auto commit, the offset of each message is stored after your handler processes it, and librdkafka commits the stored offsets in the background. This is the default and simplest mode:

```go
consumer := kafka.NewConsumer("orders").
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		// Process your message. Its offset is stored once the handler returns.
		return nil
	})
```

The `Consumer.AutoCommit` setting of the connection defines whether consumers use auto commit, and `WithAutoCommit()` overrides it for a single consumer.

#### Manual Commit

With manual commit, the handler decides when offsets are committed, by calling the `Commit`, `CommitMessage` or `CommitOffsets` methods of the consumer:

```go
consumer := kafka.NewConsumer("orders").
	WithAutoCommit(false).
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		if err := processMessage(ctx, message); err != nil {
			return err
		}

		return consumer.CommitMessage(ctx, message)
	})
```

Return the error of a failed message from the handler. Swallowing it makes the consumer move on as if the message was processed.

See the [manual commit guide](/advanced-usage/manual-commit) for the available commit methods and patterns.

### Stopping after a number of messages or an amount of time

If you want to consume a limited amount of messages, use the `StopAfterMessages` method, and to consume for a limited amount of time, use the `StopAfter` method:

```go
consumer := kafka.NewConsumer("orders").StopAfterMessages(100)

consumer = kafka.NewConsumer("orders").StopAfter(time.Hour)
```

The number of messages must be at least 1 and the time must be positive, otherwise `Build` returns an error naming the method and the value given. The messages and the time are counted again each time `Consume` is called, as is the number returned by `ConsumedMessagesCount`.

To stop once there are no messages left, see [stopping the consumer when there are no messages left](/advanced-usage/stop-consumer-after-last-message).

### Setting Kafka configuration options

To set configuration options, you can use two methods: `WithOptions`, passing a map of option names and values, or `WithOption`, passing two arguments, the option name and the option value.

```go
consumer := kafka.NewConsumer("orders").
	WithOptions(map[string]any{
		"option-name": "option-value",
	})

// Or:
consumer = kafka.NewConsumer("orders").
	WithOption("option-name", "option-value")
```

Values may be strings, booleans, numbers, or a `time.Duration`, which is given to librdkafka in milliseconds.

### Configuration callbacks

librdkafka reports some information through callbacks, which you can register on the consumer builder:

```go
consumer := kafka.NewConsumer("orders").
	OnError(func(ctx context.Context, err error) {
		slog.ErrorContext(ctx, "Kafka error.", "error", err)
	}).
	OnLog(func(ctx context.Context, log kafka.LogEvent) {
		slog.DebugContext(ctx, log.Message, "facility", log.Tag)
	}).
	OnStatistics(func(ctx context.Context, statistics string) {
		// Emitted every "statistics.interval.ms", when that option is set
	}).
	OnOffsetCommit(func(ctx context.Context, offsets []kafka.TopicPartition, err error) {
		// Called with the result of every commit librdkafka makes in the background
	})
```

The same callbacks can be set on [connections](/advanced-usage/connections), with the `OnError`, `OnLog` and `OnStatistics` fields of their configuration, where they apply to the producer and to every consumer of the connection. Each of them holds a single callback, so a consumer callback replaces the one of its connection. To receive these reports in several places, listen to the `StatisticsReported`, `KafkaErrorOccurred`, `PartitionsAssigned`, `PartitionsRevoked`, `OffsetsCommitted` and `OffsetCommitFailed` [events](/advanced-usage/events) instead. The `OnRebalance` method sets the rebalance callback, see [partition discovery](/consuming-messages/partition-discovery) for simpler ways to react to partition assignments. There is no OAUTHBEARER token refresh callback, see [SASL authentication](/advanced-usage/sasl-authentication).

Without an `OnError` callback, on the consumer or on its connection, the errors librdkafka reports are logged as warnings, or as errors when they are fatal, as librdkafka does without an error callback. This way, a broker that can't be reached or a topic that doesn't exist doesn't go unnoticed.
