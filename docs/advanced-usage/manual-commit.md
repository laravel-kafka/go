---
title: Manual Commit
weight: 5
---

By default, consumers use auto commit mode. The offset of each message is stored after your handler processes it, and librdkafka commits the stored offsets in the background every `auto.commit.interval.ms`, 5 seconds by default, and when the consumer stops. Failed messages are never committed unless they are sent to a dead letter queue or [skipped on purpose](/consuming-messages/handling-failed-messages), so auto commit already gives you at least once delivery.

If the consumer process crashes, the messages processed since the last background commit are consumed again. To make that window shorter, lower the interval:

```go
consumer, err := kafka.NewConsumer("orders").
	WithOption("auto.commit.interval.ms", 1000).
	WithHandler(handler).
	Build(ctx)
```

With manual commit, the handler decides when offsets are committed. Use it when auto commit does not fit, for instance to:

- Commit a message only after work that completes outside the handler, such as a batch written to a database.
- Commit only after a group of messages was processed.
- Wait for each commit to be acknowledged before handling the next message.

## Enabling manual commit

Call `WithAutoCommit(false)` when creating your consumer, and commit from your handler through the consumer it receives:

```go
consumer, err := kafka.NewConsumer("orders").
	WithAutoCommit(false).
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		if err := processOrder(ctx, message.Body); err != nil {
			return err
		}

		return consumer.CommitMessage(ctx, message)
	}).
	Build(ctx)
if err != nil {
	return err
}

return consumer.Consume(ctx)
```

If `processOrder` returns an error, the commit is not reached. The message is then handled as failed: it is [retried](/consuming-messages/handling-failed-messages) if the consumer retries failed messages, and then sent to the dead letter queue, skipped, or stops the consumer.

Always return the error of a failed message. Handling it without returning it makes the consumer move on as if the message was processed, and the next commit of the same partition moves past it, so the message is lost.

## Commit methods

The consumer passed to handlers has three commit methods. Each of them waits until Kafka acknowledged the commit:

```go
// Commit the offsets of the current assignment
err := consumer.Commit(ctx)

// Commit the offset right after a message
err = consumer.CommitMessage(ctx, message)

// Commit the offsets of specific partitions
err = consumer.CommitOffsets(ctx, []kafka.TopicPartition{
	{Topic: "orders", Partition: 0, Offset: 42},
	{Topic: "orders", Partition: 1, Offset: 17},
})
```

A commit with nothing to commit, because no message was handled since the last commit, isn't an error. There is no asynchronous commit, as confluent-kafka-go only commits synchronously. To find out about the commits librdkafka makes in the background, register an [offset commit callback](/consuming-messages/configuring-consumer-options#configuration-callbacks) with `OnOffsetCommit`, or listen to the `OffsetsCommitted` and `OffsetCommitFailed` [events](/advanced-usage/events).

Messages published while handling a message are flushed before each commit, so they are delivered before the consumed message is committed.

## Committing groups of messages

Kafka commits offsets per partition, so committing a message also commits every message before it in the same partition. To commit less often, process every message as it arrives and commit every few messages:

```go
handled := 0

consumer, err := kafka.NewConsumer("page-views").
	WithAutoCommit(false).
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		if err := recordPageView(ctx, message.Body); err != nil {
			return err
		}

		handled++
		if handled%100 == 0 {
			return consumer.Commit(ctx)
		}

		return nil
	}).
	OnStopConsuming(func(ctx context.Context, consumer *kafka.Consumer) {
		// Commit the messages handled since the last commit
		if err := consumer.Commit(ctx); err != nil {
			laravel.Report(ctx, err)
		}
	}).
	Build(ctx)
```

Calling `Commit` commits the offsets of every assigned partition, up to the last message the consumer received, not only the partition of the last message. With manual commit, nothing is committed when the consumer stops unless you do it, so the example commits in the `OnStopConsuming` callback. If the consumer crashes, the messages handled since the last commit are consumed again.

## Dead letter queues

Manual commit works with [dead letter queues](/consuming-messages/configuring-consumer-options#configuring-a-dead-letter-queue). A message whose handler fails is sent to the dead letter queue, so the consumer can move on:

```go
consumer, err := kafka.NewConsumer("orders").
	WithAutoCommit(false).
	RetryFailedMessages(3, time.Second).
	WithDLQTopic("orders-dlq").
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		if err := processOrder(ctx, message.Body); err != nil {
			return err
		}

		return consumer.CommitMessage(ctx, message)
	}).
	Build(ctx)
```

The consumer doesn't commit the offset of the message it sent to the dead letter queue for you in manual commit mode. It is committed with the next message your handler commits in the same partition.

## Troubleshooting

**Messages are consumed again after a restart:** the handler did not commit them before the consumer stopped. Make sure every code path that finishes processing a message commits it, or commits a later message of the same partition.

**Failed messages are not consumed again:** the handler handled the error instead of returning it, and a later commit moved past the message.

**Commits are slow:** commit groups of messages instead of every message.
