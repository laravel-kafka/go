---
title: Publishing to kafka
weight: 5
---

After configuring all your message options, use the `Send` method to send the message to Kafka, with the context you have at hand:

```go
err := kafka.Publish("topic").
	WithKey("kafka-key").
	WithHeaders(map[string]string{"header-key": "header-value"}).
	WithBody(map[string]any{"key": "value"}).
	Send(ctx)
```

The `kafka.Publish` function queues the message, and it is delivered in the background. If you need to wait until the message is delivered, use `kafka.PublishSync` instead:

```go
err := kafka.PublishSync("topic").
	WithKey("kafka-key").
	WithBody(map[string]any{"key": "value"}).
	Send(ctx)
```

You can also wait for every queued message to be delivered at any moment by calling `kafka.Flush(ctx)`, or for the messages of a single connection with `kafka.Use("analytics").Flush(ctx)`.

To change a message only in some cases, without breaking the chain, use the `When` method:

```go
err := kafka.Publish("orders").
	When(order.Priority, func(p *kafka.PendingMessage) *kafka.PendingMessage {
		return p.WithHeader("priority", "high")
	}).
	WithBody(order).
	Send(ctx)
```
