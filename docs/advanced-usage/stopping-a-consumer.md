---
title: Stop consumer on demand
weight: 6
---

Sometimes, you may want to stop your consumer based on a given message or any other condition.

You can do it by calling the `StopConsuming()` method of the `*kafka.Consumer` that is passed as the third argument of your message handler:

```go
consumer, err := kafka.NewConsumer("topic").
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		if someCondition {
			consumer.StopConsuming()
		}

		return nil
	}).
	Build(ctx)
if err != nil {
	return err
}

return consumer.Consume(ctx)
```

The consumer finishes handling the current message before it stops, and the `OnStopConsuming` callback is executed before it closes. You can also stop a consumer from outside its handler, by ending the context given to `Consume`. See [graceful shutdown](/advanced-usage/graceful-shutdown).
