---
title: Installation and Setup
weight: 3
---

From your application's root directory, add the package with `go get`:

```shell
go get go.laravelkafka.com
```

Then list the package in `Packages`, in `bootstrap/app.go`:

```go
package bootstrap

import (
	"go.laravelkafka.com"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			kafka.New(),
		},
		// ...
	}
}
```

The package works with its default configuration, reading the brokers and credentials from environment variables such as `KAFKA_BROKERS`. It adds the `kafka:consume`, `kafka:consumers`, `kafka:restart-consumers` and `make:kafka-consumer` commands to your application, and a `kafka:flush` tick that delivers the queued messages every second while your server, queue workers and consumers run.

## Configuration

There is no configuration file to publish. `kafka.New` reads the package's `kafka.Config` from your environment, `.env` file included, into a connection named `default`. These are the variables it reads, the same as the PHP package:

| Variable | Setting | Default |
| --- | --- | --- |
| `KAFKA_CONNECTION` | `Default`, the connection used when none is given | `default` |
| `KAFKA_BROKERS` | `Brokers` | `localhost:9092` |
| `KAFKA_SECURITY_PROTOCOL` | `SecurityProtocol` | `PLAINTEXT` |
| `KAFKA_USERNAME` | `SASL.Username`. SASL is used when it is set. | |
| `KAFKA_PASSWORD` | `SASL.Password` | |
| `KAFKA_MECHANISM` | `SASL.Mechanism` | `PLAIN` |
| `KAFKA_COMPRESSION_TYPE` | `Producer.Options["compression.codec"]` | `snappy` |
| `KAFKA_CONSUMER_GROUP_ID` | `Consumer.GroupID` | the slug of `APP_NAME` |
| `KAFKA_AUTO_COMMIT` | `Consumer.AutoCommit` | `true` |
| `KAFKA_CONSUMER_DEFAULT_TIMEOUT` | `Consumer.Timeout`, in milliseconds | `2000` |
| `KAFKA_OFFSET_RESET` | `Consumer.Options["auto.offset.reset"]` | `latest` |
| `KAFKA_MESSAGE_ID_KEY` | `MessageIDKey`, the header holding the id of each message | `laravel-kafka::message-id` |
| `KAFKA_CACHE_STORE` | `CacheStore`, the cache store keeping the signals of `kafka:restart-consumers` | the default cache store |

The default consumer group is named after your application, so applications consuming from the same cluster don't join each other's group by accident.

When a setting needs more than a variable, like a second connection, change it in a function given to `kafka.New`. It receives the configuration read from the environment, and changes only what it needs:

```go
kafka.New(func(cfg *kafka.Config, env *config.Env) {
	cfg.Consumers = consumers.All

	analytics := kafka.NewConnectionConfig("analytics-kafka:9092")
	analytics.Consumer.GroupID = "analytics"
	cfg.Connections["analytics"] = analytics
}),
```

This is what the configuration holds, with the settings of the `default` connection:

```go
kafka.Config{
	// The connection used when none is given, for example by kafka.Publish
	// and kafka.NewConsumer.
	Default: "default",

	// Each connection points to a Kafka cluster. Use kafka.Use("name") to
	// publish or consume using a connection other than the default one.
	// Every connection has a single producer, which is created on first use
	// and shared by every message published through it.
	Connections: map[string]kafka.ConnectionConfig{
		"default": {
			Brokers:          "localhost:9092",
			SecurityProtocol: "PLAINTEXT",

			// SASL is used when it is set, with SASL_SSL when the security
			// protocol is SSL or SASL_SSL, and SASL_PLAINTEXT otherwise.
			SASL: nil,

			// librdkafka options applied to both producers and consumers. See
			// https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
			Options: map[string]any{},

			Producer: kafka.ProducerConfig{
				// How long to wait for queued messages to be delivered when
				// flushing the producer, and how many times to try before
				// giving up.
				FlushTimeout:    time.Second,
				FlushRetries:    10,
				FlushRetrySleep: 100 * time.Millisecond,

				// How long to wait for Kafka when initializing, committing or
				// aborting a transaction, on connections with a
				// transactional.id. They take longer than publishing a
				// message, as the transaction coordinator writes to its log,
				// so allow for the latency of your cluster.
				TransactionTimeout: 30 * time.Second,

				// Turns the body of each message into bytes. A JSON
				// serializer when nil.
				Serializer: nil,

				// librdkafka options applied only to the producer.
				Options: map[string]any{"compression.codec": "snappy"},
			},

			Consumer: kafka.ConsumerConfig{
				// The consumer group of the consumers that don't name one.
				GroupID: "your-app-name",

				// Whether consumers store the offset of each message once
				// it is handled, for librdkafka to commit in the background.
				AutoCommit: true,

				// How long a consumer waits for a message before polling
				// again.
				Timeout: 2 * time.Second,

				// Turns the payload of each message into its body. A JSON
				// deserializer when nil.
				Deserializer: nil,

				// librdkafka options applied only to consumers.
				// auto.offset.reset is where a consumer group starts reading
				// without a committed offset: latest, earliest or none.
				Options: map[string]any{"auto.offset.reset": "latest"},
			},
		},
	},

	// The header holding the id of each message.
	MessageIDKey: "laravel-kafka::message-id",

	// The cache store keeping the signals of kafka:restart-consumers. The
	// default cache store of the application when empty.
	CacheStore: "",

	// The consumers kafka:consume runs by name.
	Consumers: nil,

	// The middleware every consumer's messages go through, and functions
	// that change every consumer.
	ConsumerMiddleware: nil,
	ConfigureConsumers: nil,
}
```

The application refuses to start when the configuration is invalid, such as a connection without brokers, or a default connection that isn't configured, so a mistake fails your deploy instead of your first message. See the [connections](/advanced-usage/connections) documentation for every setting of a connection.

## Reaching the package

The functions of the package, such as `kafka.Publish` and `kafka.NewConsumer`, find the package through the context you give them, the request `r` in a handler or the `ctx` your job, listener or command receives, so you never pass the package around. To read the configuration yourself, use `kafka.From`:

```go
brokers := kafka.From(ctx).Config().Connections["default"].Brokers
```
