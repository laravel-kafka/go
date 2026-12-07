---
title: Pausing partitions
weight: 9
---

A consumer can stop fetching messages from some of its partitions for a while, without leaving its consumer group, for instance when a service its handler depends on is unavailable. Call the `Pause` method of the consumer passed to handlers and callbacks, and `Resume` to fetch messages again:

```go
consumer := kafka.NewConsumer("orders").
	BeforeConsuming(func(ctx context.Context, consumer *kafka.Consumer) {
		var err error
		if payments.IsDown(ctx) {
			err = consumer.Pause()
		} else {
			err = consumer.Resume()
		}
		if err != nil {
			laravel.Report(ctx, err)
		}
	}).
	UsingHandler(OrderHandler{})
```

Without arguments, both methods apply to every partition assigned to the consumer. To pause or resume only some partitions, pass them:

```go
err := consumer.Pause(kafka.Partition("orders", 0))
```

A paused consumer keeps polling Kafka, waiting up to the consumer timeout for messages each time, so it stays in its consumer group and keeps running its `BeforeConsuming` and `AfterConsuming` callbacks, which can resume it.

Partitions can only be paused while the consumer is consuming, and pausing does not survive rebalances: a partition that is revoked and assigned again, to this or another consumer, is no longer paused. Use the `OnPartitionsAssigned` [callback](/consuming-messages/partition-discovery) to pause partitions again after a rebalance when needed.
