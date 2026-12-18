---
title: Producing messages
weight: 1
---

To publish your messages to Kafka, use the `kafka.Publish` function, passing the topic the message should be published to, and send it with the context you have at hand, the request `r` in a handler or the `ctx` your job, listener or command receives:

```go
err := kafka.Publish("topic-name").
	WithBody(map[string]any{"order_id": 1}).
	Send(r)
```

This function returns a `*kafka.PendingMessage`, which you can use to configure the message before sending it.

### Asynchronous publishing

Messages are published asynchronously by default. Calling `Send` queues the message on the producer, which delivers it in the background, so your handlers don't wait for Kafka to acknowledge each message.

Every connection reuses its producer. Queued messages are flushed, which means the application waits until Kafka acknowledged them, at the following moments:

- Every second, through the `kafka:flush` tick, while your server, your queue workers and `kafka:consume` run.
- When the server, a queue worker or a consumer shuts down, after the requests, jobs and messages in progress finish.
- Before a consumer stores or commits the offset of a message, so messages published while handling it are delivered before it is committed, and are not lost if the consumer crashes in between.
- When you call `kafka.Flush(ctx)`.

Laravel for Go applications are long running processes, so messages are not flushed when each request ends, as the PHP package does. One off commands don't run ticks: call `kafka.Flush(ctx)` before returning from them, or publish with `kafka.PublishSync`.

When a flush still has undelivered messages after its retries, it returns a `*kafka.CouldNotPublishError`, and the `kafka.PublishingFailed` event is dispatched. A flush made by the tick reports the error through your application's error handler, since there is nothing left to return it to.

A successful flush means every queued message was handled, not that every message was delivered. A message can still fail on its own, for instance when its topic does not exist or it is not acknowledged within the `message.timeout.ms` producer option. Each of those is logged, unless `kafka.PublishSync` returned it, and the `kafka.MessageDeliveryFailed` event is dispatched, with the topic, partition, key, payload, error and id of the message:

```go
package listeners

import (
	"context"
	"log/slog"

	"go.laravelkafka.com"
)

func AlertUndeliveredMessage(ctx context.Context, e kafka.MessageDeliveryFailed) error {
	slog.ErrorContext(ctx, "Kafka message not delivered.", "topic", e.Topic, "id", e.MessageID, "error", e.Err)

	return nil
}
```

Register the listener with `laravel.Listen(listeners.AlertUndeliveredMessage)` in `listeners.All`.

### Synchronous publishing

If you need to know that a message was delivered before moving on, use the `kafka.PublishSync` function. `Send` waits until Kafka acknowledges the message, and returns the reason it could not be delivered otherwise:

```go
err := kafka.PublishSync("topic-name").
	WithBody(map[string]any{"order_id": 1}).
	Send(ctx)
```

The error is yours to handle: unlike the messages queued with `kafka.Publish`, a message `kafka.PublishSync` could not deliver is not logged. The `kafka.MessageDeliveryFailed` event is still dispatched.

By default, `PublishSync` skips the wait for a batch to fill. The first synchronous send that can go out immediately opens a second Kafka client with `linger.ms` set to zero. The connection reuses it for later sends. `Publish` batches messages on the main client.

If a batch is pending on the same topic, `PublishSync` joins that batch to preserve order. When no other topics are queued on the main client, it can ask the producer to send the batch early. The flush applies to the whole client, so messages arriving during it can also go out early. The flush and the background poller can both forward reports, so `MessageDelivered` events can arrive out of order. Use the partition and offset to determine the order of messages in Kafka.

If more messages for the same topic arrive during the flush, the producer resumes normal batching until that topic drains. This keeps concurrent calls to `PublishSync` from continually interrupting a busy publisher. After you access `Producer.Client()`, the package skips the early flush because the raw client can queue messages on other topics.

In the other direction, `Publish` waits for earlier synchronous sends on that topic to finish before queuing its message. This can happen when another goroutine is publishing or a canceled wait left a message in flight. Use a context deadline to bound the wait. Other topics can still batch as usual.

Canceling the wait for a synchronous delivery does not cancel the message. The producer reports its outcome in the background. If order matters, use the same key and wait for each `Send` to return successfully before starting the next one.

Transactions, explicit `linger.ms` or `queue.buffering.max.ms` settings, and [producer statistics](/producing-messages/configuring-producers#configuration-callbacks) keep both methods on one client. To use librdkafka's usual 5 ms batching delay for both methods, set `linger.ms` to `5`.

### Publishing using another connection

Both functions use the default connection. To publish to another Kafka cluster, use the `kafka.Use` function:

```go
err := kafka.Use("analytics").
	Publish("page-views").
	WithBody(map[string]any{"path": "/"}).
	Send(ctx)
```

See the [connections](/advanced-usage/connections) documentation to learn how to configure connections.
