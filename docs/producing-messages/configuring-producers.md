---
title: Configuring your kafka producer
weight: 2
---

Each connection shares a producer, configured in the function you give to `kafka.New` in `bootstrap/app.go`.

### Defining configuration options

The `Producer.Options` field of a connection accepts any librdkafka option. You can check all available options [here][rdkafka_config]. Options defined in the `Options` field of the connection are applied to both producers and consumers.

```go
kafka.New(func(cfg *kafka.Config, env *config.Env) {
	conn := cfg.Connections["default"]
	conn.Options["client.id"] = "my-application"
	conn.Producer.Options["compression.codec"] = "snappy"
	conn.Producer.Options["enable.idempotence"] = true
	cfg.Connections["default"] = conn
}),
```

Leave `linger.ms` and its alias `queue.buffering.max.ms` unset to let `Publish` batch messages and [`PublishSync` send immediately](/producing-messages/producing-messages#synchronous-publishing). Setting either option explicitly applies that delay to both methods. Transactions always use a single client.

The Go client rejects `delivery.report.only.error=true` because a synchronous send needs a report even when it succeeds. Setting `go.delivery.reports=false` disables asynchronous delivery reports and their callbacks and events. Both methods then use the same client, and `PublishSync` still receives its own acknowledgment.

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

Setting a positive `statistics.interval.ms` keeps all sends on one producer so its statistics include every message. When the connection uses two producer clients, both can call `OnError` and `OnLog` concurrently. A broker outage can trigger a `KafkaErrorOccurred` event from each client.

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

Kafka only accepts messages from a producer with a `transactional.id` inside a transaction, so publishing through such a connection outside the function given to `Transaction` (before the first transaction, between two of them, or after the last one) returns a `*kafka.TransactionRequiredError`, before the `PublishingMessage` event is dispatched. Faked connections behave the same way. Use a separate connection without a `transactional.id` for the messages you publish outside transactions. A `transactional.id` that is `nil` or empty, for instance read from an environment variable that is not set, leaves the connection without transactions, and `ConnectionConfig.Transactional` tells whether a connection has one.

Kafka reports some transaction errors as temporary. When committing or aborting fails with a retriable error, it is retried, and when Kafka requires the transaction to be aborted, it is aborted and the function runs again. Both happen up to 3 times, which you can change with the `TransactionWithAttempts` method:

```go
err := kafka.Use("payments").TransactionWithAttempts(ctx, 5, publishPayment)
```

When the default connection is the transactional one, `kafka.Transaction` and `kafka.TransactionWithAttempts` run the transaction on it, as `kafka.Publish` publishes through it:

```go
err := kafka.Transaction(ctx, func(ctx context.Context) error {
	if err := kafka.Publish("ledger").WithBody(entry).Send(ctx); err != nil {
		return err
	}

	return kafka.Publish("invoices").WithBody(invoice).Send(ctx)
})
```

Initializing transactions, which happens before the first one, and committing or aborting a transaction wait for the transaction coordinator of the cluster, and for a commit, for its messages to be delivered. Each of these calls waits for up to 30 seconds by default, or until the deadline of the context given to `Transaction` when it is earlier, and a timeout is retried like the other retriable errors, so a transaction can block for several times that long on an unreachable cluster. Keep this in mind for requests and queued jobs with their own timeouts, and give the context a deadline to bound the whole transaction. You can change how long each call waits with the `TransactionTimeout` field of the producer configuration of the connection:

```go
payments.Producer.TransactionTimeout = time.Minute
```

When a commit times out on every attempt, `Transaction` returns the timeout, a retriable `kafka.Error` from confluent-kafka-go, but the commit may still succeed in the background, so running the transaction again could publish its messages twice. librdkafka rejects any other transaction on that producer until the commit ends, so the connection then replaces its producer, and Kafka completes or aborts the pending transaction once the new producer starts its first transaction. The same happens when an abort times out on every attempt.

As the function may run more than once, avoid side effects in it other than publishing messages. Kafka allows a single producer at a time for each `transactional.id`: when a producer starts a transaction, older producers using the same id are fenced off and their transactions fail. Every process publishing transactions, such as each server and each queue worker, must therefore use its own id, which is why the example includes the host name and the process id.

The connection has a single producer, so its transactions run one at a time, and messages published through it by other goroutines while a transaction runs belong to the transaction. Once the function returns, the transaction is being committed or aborted, and the connection stops accepting messages until the next transaction starts.

Some errors are fatal, such as a producer being fenced off. `Transaction` returns them without aborting the transaction, as the producer can't be used anymore. The connection then closes that producer, reporting the messages it still had as failed deliveries, and the next message or transaction on the connection uses a new producer. The same happens after any fatal error of a producer, inside a transaction or not, and `HasFatalError` tells whether a producer had one. As the connection replaces its producer, get it with `Producer` whenever you need it instead of keeping it.

Transactions can't be nested: starting a transaction on a connection with the context the function of another transaction on the same connection receives returns `kafka.ErrNestedTransaction`.

[rdkafka_config]:https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
