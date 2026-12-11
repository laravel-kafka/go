---
title: Setting global configurations
weight: 8
---

Configuration shared by every producer and consumer of a Kafka cluster belongs to its connection, in the package's configuration. See the [connections](/advanced-usage/connections) documentation for the available options.

## Configuring every consumer

To apply the same configuration to every consumer, add a function to the `ConfigureConsumers` field of the package's configuration, in `bootstrap/app.go`. It receives the builder of each consumer when it is built, including [consumer classes](/consuming-messages/class-structure), on any connection:

```go
kafka.New(func(cfg *kafka.Config, env *config.Env) {
	cfg.ConfigureConsumers = append(cfg.ConfigureConsumers, func(builder *kafka.ConsumerBuilder) {
		builder.
			WithOption("statistics.interval.ms", 10000).
			BeforeConsuming(func(ctx context.Context, consumer *kafka.Consumer) {
				// Runs before each iteration of the consume loop, in every consumer
			})
	})
}),
```

The function runs before each consumer's own settings apply, so the configuration of each consumer takes precedence. It is kept when using `kafkatest.New`. To add [middlewares](/advanced-usage/middlewares#global-middlewares) to every consumer, use the `ConsumerMiddleware` field instead.

## Reusing messages

The PHP package lets you add macros to the `Kafka` facade. Go has no macros, and doesn't need them: if you publish the same kind of message in many places, write a function that returns the pending message:

```go
package orders

func Shipped(order models.Order) *kafka.PendingMessage {
	return kafka.Publish("orders").
		WithKey(strconv.FormatInt(order.ID, 10)).
		WithHeader("event", "order-shipped")
}
```

Now, you can call `orders.Shipped(order).WithBody(order).Send(ctx)`.
