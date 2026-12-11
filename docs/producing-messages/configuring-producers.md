---
title: Configuring your kafka producer
weight: 2
---

Each connection has a single producer, shared by every message published through that connection. The producer is configured in the connection configuration, in the function you give to `kafka.New` in `bootstrap/app.go`.

### Defining configuration options

The `Producer.Options` field of a connection accepts any librdkafka option. You can check all available options [here][rdkafka_config]. Options defined in the `Options` field of the connection are applied to both producers and consumers.

```go
kafka.New(func(cfg *kafka.Config, env *config.Env) {
	conn := cfg.Connections["default"]
	conn.Options["client.id"] = "my-application"
	conn.Producer.Options["compression.codec"] = "snappy"
	conn.Producer.Options["enable.idempotence"] = true
	conn.Producer.Options["linger.ms"] = 5
	cfg.Connections["default"] = conn
}),
```

To enable debug mode while developing your application, set the `debug` option:

```go
conn.Options["debug"] = "all"
```

### Flushing

The `FlushTimeout`, `FlushRetries` and `FlushRetrySleep` fields of the producer configuration define how long to wait for queued messages to be delivered when flushing the producer, and how many times to try before giving up. They are one second, 10 and 100 milliseconds unless set.

To find out about messages that could not be delivered, listen to the `MessageDeliveryFailed` [event](/advanced-usage/events). To be notified of the delivery of every message, set the `OnDeliveryReport` callback of the connection.

### Configuration callbacks

librdkafka configuration callbacks, such as the error and log callbacks, are set on the connection configuration, so they are in place before its producer is created:

```go
kafka.New(func(cfg *kafka.Config, env *config.Env) {
	conn := cfg.Connections["default"]
	conn.OnError = func(ctx context.Context, err error) {
		slog.ErrorContext(ctx, "Kafka error.", "error", err)
	}
	conn.OnLog = func(ctx context.Context, log kafka.LogEvent) {
		slog.DebugContext(ctx, log.Message, "facility", log.Tag)
	}
	cfg.Connections["default"] = conn
}),
```

The available callbacks are `OnDeliveryReport`, `OnError`, `OnLog` and `OnStatistics`. Delivery failures are also dispatched as `kafka.MessageDeliveryFailed` events, so you usually don't need a delivery report callback to find out about them.

Callbacks set on a connection are applied to its producer and to the consumers created using it.

### Transactions

Transactions deliver a group of messages all together, or not at all. To use them, set a `transactional.id` in the producer options of a dedicated connection. Every message published through that connection must then be published inside a transaction:

```go
kafka.New(func(cfg *kafka.Config, env *config.Env) {
	host, _ := os.Hostname()

	payments := kafka.NewConnectionConfig(cfg.Connections["default"].Brokers)
	payments.Producer.Options["transactional.id"] = fmt.Sprintf("payments-%s-%d", host, os.Getpid())
	cfg.Connections["payments"] = payments
}),
```

Then, publish the messages inside the `Transaction` method of the connection:

```go
err := kafka.Use("payments").Transaction(ctx, func(ctx context.Context) error {
	err := kafka.Use("payments").Publish("ledger").
		WithBody(map[string]any{"order_id": 1, "amount": 100}).
		Send(ctx)
	if err != nil {
		return err
	}

	return kafka.Use("payments").Publish("invoices").
		WithBody(map[string]any{"order_id": 1}).
		Send(ctx)
})
```

The transaction is committed once the function returns `nil`. If it returns an error, the transaction is aborted, none of its messages are delivered, and `Transaction` returns the error.

Kafka reports some transaction errors as temporary. When committing fails with a retriable error, the commit is retried, and when Kafka requires the transaction to be aborted, it is aborted and the function runs again. Both happen up to 3 times, which you can change with the `TransactionWithAttempts` method:

```go
err := kafka.Use("payments").TransactionWithAttempts(ctx, 5, publishPayment)
```

As the function may run more than once, avoid side effects in it other than publishing messages. Kafka allows a single producer at a time for each `transactional.id`: when a producer starts a transaction, older producers using the same id are fenced off and their transactions fail. Every process publishing transactions, such as each server and each queue worker, must therefore use its own id, which is why the example includes the host name and the process id.

The connection has a single producer, so its transactions run one at a time, and messages published through it by other goroutines while a transaction runs belong to the transaction.

Some errors are fatal, such as a producer being fenced off. `Transaction` returns them without aborting the transaction, as the producer can't be used anymore. The connection then closes that producer, reporting the messages it still had as failed deliveries, and the next message or transaction on the connection uses a new producer. The same happens after any fatal error of a producer, inside a transaction or not, and `HasFatalError` tells whether a producer had one. As the connection replaces its producer, get it with `Producer` whenever you need it instead of keeping it.

Transactions can't be nested: starting a transaction on a connection with the context the function of another transaction on the same connection receives returns `kafka.ErrNestedTransaction`.

[rdkafka_config]:https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
