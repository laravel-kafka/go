---
title: Handling failed messages
weight: 6
---

When a message handler returns an error, or panics, the error is reported through your application's error handler, which logs it and calls your report hook. What happens to the message next depends on how the consumer is configured.

## Default behavior

Without a dead letter queue, the consumer stops when a message fails, and **the offset of the failed message is not committed**. The consumer is closed, leaving the consumer group, and `Consume` returns a `*kafka.StoppedOnFailureError`, holding the failed message and the error, which `errors.Is` and `errors.As` see through. The next consumer of the partition, including the same consumer once it is restarted, starts from the failed message, so failed messages are not lost.

```go
consumer, err := kafka.NewConsumer("orders").
	WithGroupID("orders-group").
	WithHandler(OrderHandler{}).
	Build(ctx)
if err != nil {
	return err
}

// Returns a *kafka.StoppedOnFailureError when a message fails
err = consumer.Consume(ctx)

var stopped *kafka.StoppedOnFailureError
if errors.As(err, &stopped) {
	slog.ErrorContext(ctx, "The consumer stopped on a failed message.", "offset", stopped.Message.Offset)
}
```

The consumer process is expected to exit, and to be restarted by a process monitor such as Supervisor or systemd. `kafka:consume` prints the error and exits with status 1 in that case. The failed message was already reported, so the command does not report it again. Keep in mind that:

- Messages are delivered at least once. A message can be processed again after a restart, so handlers should be idempotent.
- A message that always fails stops the consumer every time it is consumed, blocking its partition until the cause is fixed. Use a dead letter queue to move such messages out of the way.
- Make sure your process monitor keeps restarting the consumer. Supervisor, for instance, considers a process that exits within `startsecs` seconds of starting as a failed start, and gives up after `startretries` failed starts.

This works both in auto commit mode and in [manual commit](/advanced-usage/manual-commit) mode. In auto commit mode, the consumer sets the `enable.auto.offset.store` option to `false` and stores the offset of each message only after it is processed. This keeps librdkafka from committing the offset of a failed message in the background, which it would otherwise do as soon as the message is fetched.

Failed messages can be retried before they are handled as failed. After that, they can also be sent to a dead letter queue, or skipped.

## Retrying failed messages

Failures caused by a temporary problem, such as a dependency that is briefly unavailable, can be retried with the `RetryFailedMessages` method. It receives the number of retries and, optionally, the time to wait before each retry:

```go
consumer, err := kafka.NewConsumer("orders").
	WithGroupID("orders-group").
	RetryFailedMessages(3, time.Second).
	WithDLQ().
	WithHandler(OrderHandler{}).
	Build(ctx)
```

When the handler returns an error, it is called again with the same message, up to the given number of times. Middleware run again on every attempt. The `Attempts` field of the message holds how many times the handler was called with it, including the current call:

```go
func handle(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
	if message.Attempts > 1 {
		slog.InfoContext(ctx, "Retrying a message.", "offset", message.Offset)
	}

	// ...
	return nil
}
```

[Consumer types](/consuming-messages/class-structure) set the same with the `Tries` and `Backoff` fields of their `ConsumerOptions`, which follow the conventions of queued jobs: `Tries` is the total number of attempts, including the first one, so the last attempt is the one where `Attempts` equals `Tries`. A consumer type with `Tries: 3` and `Backoff: []time.Duration{time.Second}` is the same as `RetryFailedMessages(2, time.Second)`. To retry only some errors with `RetryFailedMessagesWhen`, described below, call it from the `Configure` method of the type instead. It replaces what `Tries` and `Backoff` set, and takes the number of retries rather than tries.

Once all retries are used, the message is handled as failed: the [failure callback](#being-notified-of-failed-messages) is called, and the message is sent to the dead letter queue, stops the consumer, or is skipped, depending on the configuration. Retries also end early when the consumer is asked to stop, for instance by Ctrl+C or `SIGTERM`.

Some failures will never succeed no matter how many times the handler is called, such as a validation error or a database constraint violation. To retry only some of them, use the `RetryFailedMessagesWhen` method. Its function receives the error returned by the handler, and the message is retried only when the function returns `true`:

```go
consumer, err := kafka.NewConsumer("orders").
	WithGroupID("orders-group").
	RetryFailedMessagesWhen(3, func(err error) bool {
		var timeout net.Error

		return errors.As(err, &timeout) && timeout.Timeout()
	}, time.Second).
	WithHandler(OrderHandler{}).
	Build(ctx)
```

The function is called after each failed attempt. When it returns `false`, the remaining retries are skipped and the message is handled as failed right away.

To wait longer before each retry, pass several backoffs. Each retry waits for the backoff at its position, and the last one is used for the remaining retries:

```go
consumer, err := kafka.NewConsumer("orders").
	RetryFailedMessages(5, time.Second, 5*time.Second, 10*time.Second).
	WithHandler(OrderHandler{}).
	Build(ctx)
```

The consumer waits during the backoff, so no other message is consumed while a message is being retried. Keep the total time spent retrying a message (the number of retries multiplied by the backoff, plus the time the handler takes) well below the `max.poll.interval.ms` consumer option, 5 minutes by default. A consumer that does not poll Kafka within that interval is removed from the consumer group. Longer outages are better handled by a dead letter queue or by letting the consumer stop.

## Sending failed messages to a dead letter queue

When a dead letter queue is configured with `WithDLQ` or `WithDLQTopic`, failed messages are published to the dead letter queue topic before their offsets are committed, and the consumer moves on to the next message instead of stopping. See [configuring a dead letter queue](/consuming-messages/configuring-consumer-options) for details.

[Consumer definitions](/consuming-messages/class-structure) set the dead letter queue topic in the `DLQ` field of their options, like `DLQ: "orders-dlq"`, or call `builder.WithDLQ()` from their `Configure` method to name it after the first topic.

## Skipping failed messages

If losing a failed message is acceptable, use the `SkipFailedMessages` method. The consumer then commits the offset of the failed message and moves on to the next one, so **the failed message is not consumed again**:

```go
consumer, err := kafka.NewConsumer("page-views").
	WithGroupID("analytics").
	SkipFailedMessages().
	WithHandler(PageViewHandler{}).
	Build(ctx)
```

A `kafka.MessageSkipped` event is dispatched for every skipped message, with the message and the error that made it fail, so you can monitor them:

```go
func LogSkippedMessage(ctx context.Context, e kafka.MessageSkipped) error {
	slog.WarnContext(ctx, "Kafka message skipped.",
		"topic", e.Message.Topic,
		"offset", e.Message.Offset,
		"error", e.Err,
	)

	return nil
}
```

Register the listener in `listeners.All`:

```go
var All = []laravel.Listener{
	laravel.Listen(LogSkippedMessage),
}
```

When a dead letter queue is also configured, failed messages are sent to it instead of being skipped.

Skipping is useful when a failure is permanent, like a message that can not be deserialized, which would stop the consumer every time it is restarted. A failure that is temporary, like a database or a cache that is down, is better handled by stopping the consumer, because the message can succeed once the consumer is restarted. To skip only some failures, use the `SkipFailedMessagesWhen` method. Its function receives the error that made the message fail, and the message is skipped only when the function returns `true`:

```go
consumer, err := kafka.NewConsumer("orders").
	WithGroupID("orders-group").
	SkipFailedMessagesWhen(func(err error) bool {
		return errors.Is(err, orders.ErrInvalidOrder)
	}).
	WithHandler(OrderHandler{}).
	Build(ctx)
```

When the function returns `false`, the consumer stops, as it would without `SkipFailedMessagesWhen`. The function receives the error returned while processing the message, not an error returned by the failure callback, and it is not called when the message is sent to a dead letter queue.

[Consumer types](/consuming-messages/class-structure) decide it with a `ShouldSkipFailedMessage` method, which receives the error the same way. Without the method, failed messages are not skipped:

```go
func (StoreOrder) ShouldSkipFailedMessage(err error) bool {
	return errors.Is(err, orders.ErrInvalidOrder)
}
```

Return `true` to skip every failed message, like calling `SkipFailedMessages`. The method is asked once per failed message, after its retries are used, with the error of the last attempt.

## Being notified of failed messages

To run some code when a message is handled as failed, once its retries are used, give a [consumer type](/consuming-messages/class-structure) a `Failed` method:

```go
func (StoreOrder) Failed(ctx context.Context, message *kafka.ConsumerMessage, err error) error {
	return db.Table("failed_orders").Insert(ctx, db.Values{
		"offset": message.Offset,
		"error":  err.Error(),
	})
}
```

When building a consumer yourself, use the `OnMessageFailed` method of the consumer builder:

```go
consumer, err := kafka.NewConsumer("orders").
	OnMessageFailed(func(ctx context.Context, message *kafka.ConsumerMessage, err error) error {
		// ...
		return nil
	}).
	WithHandler(OrderHandler{}).
	Build(ctx)
```

The callback runs before the message is sent to the dead letter queue, skipped, or stops the consumer, and it can't change what happens to it. An error returned by the callback, or a panic in it, is reported, and the message is handled as usual.

To be notified of the failed messages of every consumer, listen to the `MessageFailed` [event](/advanced-usage/events), which is dispatched right before the failure callback is called. The `RetryingMessage` event is dispatched before each retry.
