---
title: Middlewares
weight: 5
---

Middlewares provide a convenient way to inspect, filter or transform your Kafka messages before they reach the handler. A middleware receives the context, the message and the next step of the pipeline, and whatever it passes to `next` is what the handler receives. Not calling `next` skips the handler for that message, which is then considered handled.

### Writing middlewares

A middleware is a `kafka.Middleware`, a function receiving the context, the message and the next step:

```go
func(ctx context.Context, message *kafka.ConsumerMessage, next kafka.Next) error {
	// Perform some work here

	return next(ctx, message)
}
```

To give a middleware dependencies or settings, write a function that returns it:

```go
func RequireHeader(name string) kafka.Middleware {
	return func(ctx context.Context, message *kafka.ConsumerMessage, next kafka.Next) error {
		if _, ok := message.Headers[name]; !ok {
			return fmt.Errorf("the message has no %s header", name)
		}

		return next(ctx, message)
	}
}

func LogMessages(ctx context.Context, message *kafka.ConsumerMessage, next kafka.Next) error {
	err := next(ctx, message)

	slog.InfoContext(ctx, "Kafka message handled.", "topic", message.Topic, "offset", message.Offset)

	return err
}
```

Middlewares can also add values to the context, which the handler receives, such as the tenant a message belongs to:

```go
func SetTenant(ctx context.Context, message *kafka.ConsumerMessage, next kafka.Next) error {
	return next(log.With(ctx, "tenant", message.Headers["tenant"]), message)
}
```

The same middleware handles every message, so don't keep state about a single message in the variables it captures.

Each attempt at handling a message gets its own copy of the headers, so a middleware that changes them only changes them for that attempt. A retry starts again from the headers read from Kafka, and a message sent to the dead letter queue keeps the headers it was read with.

### Registering middlewares

In a [consumer class](/consuming-messages/class-structure), list the middlewares in the `Middleware` field of its options:

```go
func (StoreOrder) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{
		Topics: []string{"orders"},
		Middleware: []kafka.Middleware{
			LogMessages,
			RequireHeader("tenant"),
			func(ctx context.Context, message *kafka.ConsumerMessage, next kafka.Next) error {
				return next(ctx, message)
			},
		},
	}
}
```

When building a consumer yourself, use the `WithMiddleware` method, which takes any number of middlewares:

```go
consumer, err := kafka.NewConsumer("orders").
	WithMiddleware(LogMessages, RequireHeader("tenant")).
	UsingHandler(handler).
	Build(ctx)
```

Middlewares run in the order they are registered, so the first one wraps all the others. When failed messages are [retried](/consuming-messages/handling-failed-messages), the middlewares run again on every attempt, and an error returned by a middleware, or a panic, makes the message fail like one of the handler.

### Global middlewares

To run middlewares for every consumer, list them in the `ConsumerMiddleware` field of the package's configuration, in `bootstrap/app.go`:

```go
kafka.New(func(cfg *kafka.Config, env *config.Env) {
	cfg.ConsumerMiddleware = []kafka.Middleware{
		LogMessages,
		SetTenant,
	}
}),
```

Global middlewares apply to every consumer, including [consumer classes](/consuming-messages/class-structure), on any connection. They run before the middlewares of each consumer. They are kept when using `kafkatest.New`, so your tests go through them as well.
