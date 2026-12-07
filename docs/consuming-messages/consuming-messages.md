---
title: Consuming messages
weight: 8
---

After configuring the consumer, call the `Build` method to create it, and then the `Consume` method to start consuming messages:

```go
consumer, err := kafka.NewConsumer("topic").
	UsingHandler(Handler{}).
	Build(ctx)
if err != nil {
	return err
}

return consumer.Consume(ctx)
```

`Build` returns an error when the configuration is invalid, such as a dead letter queue without a topic to name it after, or a consumer without topics.

The `Consume` method runs until the consumer is stopped, either when its context ends (see [graceful shutdown](/advanced-usage/graceful-shutdown)), by the [handler](/advanced-usage/stopping-a-consumer), by one of the limits set with `StopAfterMessages`, `StopAfter` or `StopWhenEmpty`, or when a message [fails](/consuming-messages/handling-failed-messages) and there is no dead letter queue. It returns `nil` when the consumer stopped normally, and the error that stopped it otherwise.

Consumer types are run with the `kafka:consume` command instead, see [consumer classes](/consuming-messages/class-structure).
