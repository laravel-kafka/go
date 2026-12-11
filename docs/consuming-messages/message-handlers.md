---
title: Message handlers
weight: 5
---

Now that you have created your kafka consumer, you must create a handler for the messages it receives. A handler receives the application's context, the consumed message and the consumer, and returns an error. It can be a function, given to the `WithHandlerFunc` method, or a type implementing the `kafka.Handler` interface, given to the `WithHandler` method:

```go
consumer := kafka.NewConsumer("orders").
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		// Handle your message here

		return nil
	})
```

The context carries your application, so the handler's queries run on your database, and `config.From(ctx)` and your services work in it as they do in a job. To keep a consumer and its configuration in a single type, see [consumer classes](/consuming-messages/class-structure).

## The consumed message

The `*kafka.ConsumerMessage` the handler receives has the message properties as fields:

- `Body`: the body of the message. With the default JSON deserializer, it is already decoded, a JSON object becoming a `map[string]any`. Use `kafka.BodyAs[T](message)` to read it into a type of your own.
- `Payload`: the message as it was read from Kafka, before it was deserialized.
- `Key`: the key of the message.
- `Headers`: the headers of the message.
- `Topic`: the topic the message was consumed from.
- `Partition`: the partition the message was consumed from.
- `Offset`: the offset of the message in its partition.
- `Timestamp`: the timestamp of the message, as a `time.Time`.
- `Attempts`: how many times the handler was called with this message, including the current call, when failed messages are [retried](/consuming-messages/handling-failed-messages).

The `ID()` method returns the id of the message. See [message ids](/producing-messages/configuring-message-payload#message-ids).

`kafka.BodyAs` decodes a JSON payload directly into the type you name, so large numbers keep their precision:

```go
type Order struct {
	ID     int64  `json:"id"`
	Status string `json:"status"`
}

func handle(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
	order, err := kafka.BodyAs[Order](message)
	if err != nil {
		return err
	}

	// Process the order
	return nil
}
```

## Handler types

Handler types implement the `kafka.Handler` interface, so they can hold the services they need in their fields:

```go
type ProcessOrder struct {
	Orders *orders.Service
}

func (h ProcessOrder) Handle(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
	order, err := kafka.BodyAs[Order](message)
	if err != nil {
		return err
	}

	return h.Orders.Process(ctx, order)
}
```

Then pass it to the consumer builder with the `WithHandler` method:

```go
consumer, err := kafka.NewConsumer("orders").
	WithHandler(ProcessOrder{Orders: services.From(ctx).Orders}).
	Build(ctx)
if err != nil {
	return err
}

return consumer.Consume(ctx)
```

## Failures

When the handler returns an error, or panics, the message is handled as failed: it is retried if the consumer [retries failed messages](/consuming-messages/handling-failed-messages#retrying-failed-messages), and then sent to the dead letter queue, skipped, or stops the consumer, depending on the configuration. A panic becomes a `*kafka.PanicError`, holding the value it panicked with and the stack. Return the errors of your handler, since swallowing them makes the consumer move on as if the message was processed.

## Committing from handlers

The consumer passed to handlers can commit offsets itself, which is useful in [manual commit](/advanced-usage/manual-commit) mode:

```go
consumer := kafka.NewConsumer("orders").
	WithAutoCommit(false).
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		if err := processOrder(ctx, message.Body); err != nil {
			return err
		}

		return consumer.CommitMessage(ctx, message)
	})
```

It can also stop the consumer, see [stopping a consumer on demand](/advanced-usage/stopping-a-consumer).
