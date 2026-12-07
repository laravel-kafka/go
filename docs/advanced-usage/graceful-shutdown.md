---
title: Graceful shutdown
weight: 2
---

Stopping consumers gracefully ensures you don't kill a process halfway through processing a consumed message.

`kafka:consume` stops the same way `queue:work` does. When the process receives `SIGINT` (Ctrl+C) or `SIGTERM`, Laravel ends the command's context, and the consumer finishes the message it is handling, stops consuming, and closes, committing the stored offsets and leaving the consumer group. The handler receives a context that carries the command's values but doesn't end with it, so its queries and HTTP calls run to the end instead of failing halfway. The consumer stops with the `kafka.StopSignal` reason.

A consumer you run yourself behaves the same: `Consume(ctx)` stops once `ctx` ends, after the current message.

When the signal arrives while a failed message is being [retried](/consuming-messages/handling-failed-messages), the remaining retries are skipped and the message is handled as failed right away, without waiting for the rest of the backoff.

The consumer notices the signal once it gets back from Kafka, which takes up to the consumer timeout (`Consumer.Timeout`, two seconds by default) when no message arrives. Process monitors such as Supervisor send a signal and wait for the process to exit before killing it. Make sure they wait longer than the time your handler takes to process a message, see [running consumers in production](/advanced-usage/running-consumers-in-production).

### Running callbacks when the consumer stops

If your app needs to run some code when the consumer stops consuming messages, use the `OnStopConsuming` method of the consumer builder. The callback runs when the consumer stops normally, for instance after a signal or once it reached the limits set with `StopAfterMessages` or `StopAfter`, but not when it stops because of an error:

```go
consumer, err := kafka.NewConsumer("topic").
	UsingHandler(Handler{}).
	OnStopConsuming(func(ctx context.Context, consumer *kafka.Consumer) {
		// Do something when the consumer stops consuming messages
	}).
	Build(ctx)
if err != nil {
	return err
}

return consumer.Consume(ctx)
```

To run code whenever any consumer stops, including when it stops because of an error, listen to the `ConsumerStopped` [event](/advanced-usage/events). Its `Reason` field tells why the consumer stopped.
