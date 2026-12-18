---
title: Events
weight: 10
---

The package dispatches events through your application's [event dispatcher](https://laravel.com/go/docs/events) while publishing and consuming messages, which you can listen to for logging, monitoring or metrics. All of them are structs of the `kafka` package. Register their listeners in `listeners.All`, as for any event:

```go
package listeners

import (
	"context"
	"log/slog"

	"go.laravelkafka.com"
	laravel "go.laravel.com"
)

var All = []laravel.Listener{
	laravel.Listen(LogFailedMessages),
}

func LogFailedMessages(ctx context.Context, e kafka.MessageFailed) error {
	slog.WarnContext(ctx, "Kafka message failed.",
		"consumer", e.Consumer.Name(),
		"topic", e.Message.Topic,
		"offset", e.Message.Offset,
		"error", e.Err,
	)

	return nil
}
```

An error a listener returns is reported, and never fails the message or the consumer. Every event about a single message carries the [id of the message](/producing-messages/configuring-message-payload#message-ids), through the `ID()` method of its message or its `MessageID` field, so you can follow a message across events and applications.

### Producer events

| Event | Dispatched when | Fields |
| --- | --- | --- |
| `PublishingMessage` | A message is about to be serialized and queued on the producer. | `Message`, the `*kafka.Message` being published, and `Connection`. |
| `MessagePublished` | A message was queued on the producer. It is delivered in the background, so this does not mean Kafka received it. | `Message`, the published `*kafka.Message`, and `Connection`. |
| `MessageDelivered` | Kafka acknowledged a queued message. | `Topic`, `Partition`, `Offset`, `Key`, `MessageID` and `Connection`. |
| `MessageDeliveryFailed` | A queued message could not be delivered, for instance because its topic does not exist or it was not acknowledged within `message.timeout.ms`. | `Topic`, `Partition`, `Key`, `Payload`, `Headers`, `Err`, `MessageID` and `Connection`. |
| `PublishingFailed` | Flushing the producer failed, after its retries. The error is also returned by the flush, or reported when the flush tick runs it. | `Err`, a `*kafka.CouldNotPublishError`, and `Connection`. |

The `Connection` of the producer events is the name of the connection the message was published on, as configured in `Config.Connections`, so listeners can tell the clusters of an application apart, or publish a message again on the same one.

Delivery reports arrive in the background, as Kafka acknowledges each message, so `MessageDelivered` and `MessageDeliveryFailed` are dispatched after the code that published the message returned, with a context that carries your application but not the values of the request or job that published it. A message published with `PublishSync` dispatches them before `Send` returns unless you cancel the wait, in which case the producer dispatches them in the background. See [producing messages](/producing-messages/producing-messages) for when queued messages are flushed.

### Consumer events

Every consumer event has a `Consumer` field, the `*kafka.Consumer` that dispatched it. Its `Name()`, `ConnectionName()`, `GroupID()` and `Topics()` methods tell which consumer it is, see [naming consumers](/consuming-messages/class-structure#naming-consumers).

| Event | Dispatched when | Other fields |
| --- | --- | --- |
| `ConsumerStarting` | The consumer starts consuming, before it connects to Kafka. | |
| `PartitionsAssigned` | Partitions were assigned to the consumer, on a consumer group rebalance. | `Partitions`, a list of `kafka.TopicPartition`. |
| `PartitionsRevoked` | Partitions were revoked from the consumer, on a consumer group rebalance. | `Partitions`, a list of `kafka.TopicPartition`. |
| `ConsumingMessage` | A message was received, before it is deserialized and handled. | `Message`, the received `*kafka.ConsumerMessage`, with its raw `Payload`. |
| `MessageConsumed` | The handler processed a message. | `Message`, the `*kafka.ConsumerMessage` the handler received, with its attempt number. |
| `RetryingMessage` | The handler failed and the message will be [retried](/consuming-messages/handling-failed-messages#retrying-failed-messages), after the backoff. | `Message`, with the number of the attempt that failed, and `Err`. |
| `MessageFailed` | A message is handled as failed, once its retries are used, before it is sent to the dead letter queue, skipped, or stops the consumer. | `Message`, the `*kafka.ConsumerMessage` the handler last received, and `Err`. A message that can't be deserialized fails right away, without a body. |
| `MessageSentToDLQ` | A failed message was sent to the dead letter queue. | `Message`, the consumed `*kafka.ConsumerMessage`, `Err`, `Topic`, the dead letter queue, and `Payload`, `Key` and `Headers`, as published to the dead letter queue. |
| `MessageSkipped` | A failed message was skipped, because the consumer [skips failed messages](/consuming-messages/handling-failed-messages#skipping-failed-messages) and has no dead letter queue. | `Message`, the `*kafka.ConsumerMessage` the handler last received, and `Err`. |
| `OffsetsCommitted` | librdkafka reported committed offsets, such as the background commits of auto commit. | `Offsets`, a list of `kafka.TopicPartition` holding the committed offsets. |
| `OffsetCommitFailed` | Offsets could not be committed. | `Offsets` and `Err`. |
| `ConsumerStopped` | The consumer stopped consuming and left its consumer group. | `Reason`, a `kafka.StopReason`, and `Err`, the error that stopped the consumer, if any. |

`ConsumerStopped` is dispatched whether the consumer stopped normally or because of an error, which `Consume` returns right after the event. Its `Reason` tells why the consumer stopped:

| Reason | The consumer stopped because |
| --- | --- |
| `kafka.StopRequested` | It was asked to stop through [`StopConsuming()`](/advanced-usage/stopping-a-consumer). |
| `kafka.StopSignal` | The context given to `Consume` ended, as it does when `kafka:consume` receives `SIGINT` or `SIGTERM`, see [graceful shutdown](/advanced-usage/graceful-shutdown). |
| `kafka.StopRestart` | Consumers were asked to restart through the [`kafka:restart`](/advanced-usage/running-consumers-in-production#restarting-consumers-after-deployments) command. |
| `kafka.StopEmpty` | There were no messages left in its partitions, with [`StopWhenEmpty()`](/advanced-usage/stop-consumer-after-last-message). |
| `kafka.StopMessageLimit` | It handled the number of messages given to `StopAfterMessages()`. |
| `kafka.StopTimeLimit` | It ran for the time given to `StopAfter()`. |
| `kafka.StopFailed` | An error stopped it, for instance a failed message. |

Faked consumers dispatch the same message events, along with `ConsumerStarting` and `ConsumerStopped`, see [mocking your kafka consumer](/testing/mocking-your-kafka-consumer).

### Client events

These events are dispatched for librdkafka reports that are not tied to a single message. They have a `Connection` field, the name of the connection, and a `Consumer` field, the consumer that reported them, or `nil` when a producer reported them.

| Event | Dispatched when | Other fields |
| --- | --- | --- |
| `StatisticsReported` | librdkafka reported its statistics, every `statistics.interval.ms`. | `Statistics`, the decoded [statistics](https://github.com/confluentinc/librdkafka/blob/master/STATISTICS.md), including the lag of each partition of a consumer. |
| `KafkaErrorOccurred` | librdkafka reported an error, such as brokers that can't be reached. It recovers from most of them by itself. | `Err`, usually a confluent-kafka-go `kafka.Error`, with its code. |

Statistics are disabled by default. Enable them by setting the `statistics.interval.ms` option of a connection, in milliseconds. Consumers report them while consuming, and producers in the background.

The `OnStatistics`, `OnError`, `OnRebalance` and `OnOffsetCommit` [configuration callbacks](/consuming-messages/configuring-consumer-options#configuration-callbacks) are still called when these events are dispatched, so you can use both.

<x-docs.tip title="Hot tip!">
To check that your code dispatched an event in a test, use the event fake of Laravel for Go, <code>eventtest.New(client)</code>. Pass <code>eventtest.Only(kafka.MessageSentToDLQ{})</code> to fake only the events you assert on, so the others still reach their listeners.
</x-docs.tip>
