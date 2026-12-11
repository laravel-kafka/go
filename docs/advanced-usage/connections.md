---
title: Connections
weight: 1
---

A connection holds everything needed to talk to a Kafka cluster: the brokers, the authentication settings and the librdkafka options used by producers and consumers. Connections live in the `Connections` field of the package's configuration, and the `Default` field defines which one is used when you don't specify one. The environment configures the `default` connection, and the functions given to `kafka.New`, in `bootstrap/app.go`, add more:

```go
kafka.New(func(cfg *kafka.Config, env *config.Env) {
	analytics := kafka.NewConnectionConfig(env.String("KAFKA_ANALYTICS_BROKERS", "localhost:9092"))
	analytics.SecurityProtocol = "SASL_SSL"
	analytics.SASL = &kafka.SASL{
		Mechanism: "SCRAM-SHA-512",
		Username:  env.String("KAFKA_ANALYTICS_USERNAME", ""),
		Password:  env.String("KAFKA_ANALYTICS_PASSWORD", ""),
	}
	analytics.Producer.Options["enable.idempotence"] = true
	analytics.Consumer.GroupID = "analytics"

	cfg.Connections["analytics"] = analytics
}),
```

Like the `Configure` option of your application, the function receives the environment, `.env` file included, to read the settings of your connections from. An invalid value, such as a number that doesn't parse, stops the application with the other configuration errors. `kafka.NewConnectionConfig` returns a connection with the same defaults as the `default` connection. Connections are values, so to change a field of an existing connection, change a copy and put it back:

```go
conn := cfg.Connections["default"]
conn.Consumer.Timeout = 5 * time.Second
cfg.Connections["default"] = conn
```

The application refuses to start when a connection has no brokers, or when the default connection isn't configured.

### Using a connection

The `kafka.Publish`, `kafka.PublishSync` and `kafka.NewConsumer` functions use the default connection. To use another one, call the same methods on the connection returned by `kafka.Use`:

```go
err := kafka.Use("analytics").Publish("page-views").WithBody(view).Send(ctx)

consumer, err := kafka.Use("analytics").Consumer("page-views").
	WithHandler(PageViewHandler{}).
	Build(ctx)
```

`kafka.Use` only stores the name of the connection, so you may keep the connection in a variable. [Consumer classes](/consuming-messages/class-structure) use the connection named by the `Connection` field of their options.

### Configuration reference

| Field | Description |
| --- | --- |
| `Brokers` | A comma separated list of brokers. |
| `SecurityProtocol` | The security protocol: `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`. |
| `SASL` | The SASL `Mechanism`, `Username` and `Password`. SASL is used when it is set, with the `SASL_SSL` protocol when `SecurityProtocol` is `SSL` or `SASL_SSL`, and `SASL_PLAINTEXT` otherwise. |
| `Options` | librdkafka options applied to both producers and consumers. |
| `Producer.Options` | librdkafka options applied only to the producer. |
| `Producer.Serializer` | The serializer of the published messages. A `kafka.JSONSerializer` when nil. |
| `Producer.FlushTimeout` | How long to wait for queued messages to be delivered when flushing the producer. |
| `Producer.FlushRetries` | How many times to try flushing before giving up. |
| `Producer.FlushRetrySleep` | How long to wait between flush attempts. |
| `Producer.TransactionTimeout` | How long to wait for Kafka when initializing, committing or aborting a transaction. Defaults to 30 seconds. |
| `Consumer.GroupID` | The default consumer group id. |
| `Consumer.AutoCommit` | Whether consumers store the offset of each message once it is handled, for librdkafka to commit in the background. |
| `Consumer.Timeout` | How long the consumer waits for a message before polling again. |
| `Consumer.Options` | librdkafka options applied only to consumers. |
| `Consumer.Deserializer` | The deserializer of the consumed messages. A `kafka.JSONDeserializer` when nil. |
| `OnDeliveryReport` | A function receiving the delivery report of each message the producer publishes. |
| `OnError` | A function receiving the errors librdkafka reports that aren't tied to a message. Without one, they are logged. |
| `OnLog` | A function receiving the log lines of librdkafka. |
| `OnStatistics` | A function receiving the statistics librdkafka emits every `statistics.interval.ms`. |

The consumer builder methods, such as `WithSASL`, `WithOptions` and `WithAutoCommit`, can still be used to override the connection configuration for a single consumer.
