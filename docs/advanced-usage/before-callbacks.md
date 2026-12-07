---
title: Before and after callbacks
weight: 8
---

The consumer fetches messages from Kafka in a loop, waiting up to the consumer timeout (the `Consumer.Timeout` field of the connection configuration) for a message on each iteration. The `BeforeConsuming` and `AfterConsuming` callbacks run before and after each iteration, whether a message was received or not. As an example, you can use them to make your consumer wait while your application is in maintenance mode.

The callbacks get executed in the order they are defined, and they receive the context and the `*kafka.Consumer`:

```go
consumer, err := kafka.NewConsumer("topic").
	BeforeConsuming(func(ctx context.Context, consumer *kafka.Consumer) {
		for laravel.IsDownForMaintenance(ctx) {
			time.Sleep(time.Second)
		}
	}).
	AfterConsuming(func(ctx context.Context, consumer *kafka.Consumer) {
		// Runs after each iteration, whether a message was consumed or not
	}).
	Build(ctx)
```

These callbacks are not middlewares, so you can not interact with the consumed message. To run code for each message, use a [middleware](/advanced-usage/middlewares). You can add as many callbacks as you need, so you can divide different tasks into different callbacks.
