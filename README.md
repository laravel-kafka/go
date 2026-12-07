# Laravel Kafka for Go

Produce and consume Kafka messages in [Laravel for Go](https://laravel.com/go) applications, with the fluent API of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) PHP package v3. The package talks to Kafka through librdkafka, using [confluent-kafka-go](https://github.com/confluentinc/confluent-kafka-go), so every librdkafka option you used in PHP works the same way here.

```go
err := kafka.Publish("orders").
	WithKey("42").
	WithBody(order).
	Send(ctx)
```

## Installation

```shell
go get github.com/mateusjunges/laravel-kafka-go
```

The package needs Go 1.27 or newer, and cgo. confluent-kafka-go ships librdkafka prebuilt for Linux and macOS, so there is nothing else to install. Read [the confluent-kafka-go documentation](https://github.com/confluentinc/confluent-kafka-go#librdkafka) to build against your own librdkafka, or for Alpine (`-tags musl`).

List the package in `bootstrap/app.go`:

```go
package bootstrap

import (
	"github.com/mateusjunges/laravel-kafka-go"
	laravel "go.laravel.com"

	"app/consumers"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			kafka.New(func(cfg *kafka.Config) {
				cfg.Consumers = consumers.All
			}),
		},
		// ...
	}
}
```

The package adds the `kafka:consume`, `kafka:consumers` and `kafka:restart-consumers` commands, and a `kafka:flush` tick that delivers queued messages every second.

## Configuration

There is no configuration file to publish. The package reads the same environment variables as the PHP package into a `default` connection, so your `.env` keeps working:

| Variable | Setting | Default |
| --- | --- | --- |
| `KAFKA_CONNECTION` | `Config.Default` | `default` |
| `KAFKA_BROKERS` | `Brokers` | `localhost:9092` |
| `KAFKA_SECURITY_PROTOCOL` | `SecurityProtocol` | `PLAINTEXT` |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_MECHANISMS` | `SASL` | none, `PLAIN` mechanism |
| `KAFKA_COMPRESSION_TYPE` | `Producer.Options["compression.codec"]` | `snappy` |
| `KAFKA_CONSUMER_GROUP_ID` | `Consumer.GroupID` | the slug of `APP_NAME` |
| `KAFKA_AUTO_COMMIT` | `Consumer.AutoCommit` | `true` |
| `KAFKA_CONSUMER_DEFAULT_TIMEOUT` | `Consumer.Timeout`, in milliseconds | `2000` |
| `KAFKA_OFFSET_RESET` | `Consumer.Options["auto.offset.reset"]` | `latest` |
| `MESSAGE_ID_KEY` | `Config.MessageIDKey` | `laravel-kafka::message-id` |

With SASL credentials, the SASL protocol that keeps the encryption of `KAFKA_SECURITY_PROTOCOL` is used: `SASL_SSL` for `SSL`, and `SASL_PLAINTEXT` otherwise.

The functions given to `kafka.New` change the settings after they are read from the environment. Add connections, each one pointing to a Kafka cluster, and set librdkafka options for producers and consumers alike (`Options`), or for one of them (`Producer.Options`, `Consumer.Options`):

```go
kafka.New(func(cfg *kafka.Config) {
	analytics := kafka.NewConnectionConfig("analytics-kafka:9092")
	analytics.Producer.Options["linger.ms"] = 50
	cfg.Connections["analytics"] = analytics

	cfg.Connections["default"].Options["debug"] = "consumer"
})
```

An invalid configuration, such as a connection without brokers, stops the application when it starts. A connection may also set `OnDeliveryReport`, `OnError`, `OnLog` and `OnStatistics` callbacks, the counterparts of `onDeliveryReport()` and its siblings in PHP.

## Producing messages

`kafka.Publish` takes the topic, and `Send` queues the message on the producer of the connection, which delivers it in the background. The body is serialized as JSON by default:

```go
err := kafka.Publish("orders").
	WithKey(strconv.FormatInt(order.ID, 10)).
	WithHeaders(map[string]string{"source": "checkout"}).
	WithHeader("priority", "high").
	WithBody(order).
	Send(r)
```

Each connection has a single producer, shared by every message published through it. Queued messages are flushed every second while the server, queue workers and consumers run, once more when they shut down, before a consumer stores the offset of a message, and when you call `kafka.Flush(ctx)`. A one off command doesn't run ticks, so call `kafka.Flush(ctx)` before it returns, or publish with `kafka.PublishSync`, whose `Send` waits until Kafka acknowledges the message and returns the delivery error otherwise.

Publish through another connection with `kafka.Use`:

```go
err := kafka.Use("analytics").Publish("page-views").WithBody(view).Send(ctx)
```

Build a message yourself with `kafka.NewMessage()` to know its id before publishing it, and pass it to `WithMessage`. The changes made on the pending message apply to a copy of it:

```go
message := kafka.NewMessage().WithKey("42").WithBody(order)
log.Println(message.ID())

err := kafka.Publish("orders").WithMessage(message).Send(ctx)
```

Replace the JSON serializer of a connection with `Producer.Serializer`, or of a single message with `UsingSerializer`. The package ships `kafka.JSONSerializer` and `kafka.RawSerializer`, which publishes `[]byte` and `string` bodies as they are. A serializer implements `Serialize(ctx, *kafka.Message) ([]byte, error)`.

### Transactions

Messages published inside `Transaction` are delivered all together, or not at all. The connection's producer options need a `transactional.id`:

```go
err := kafka.Use("payments").Transaction(ctx, func(ctx context.Context) error {
	if err := kafka.Use("payments").Publish("payments").WithBody(payment).Send(ctx); err != nil {
		return err
	}

	return kafka.Use("payments").Publish("ledger").WithBody(entry).Send(ctx)
})
```

Commits that Kafka says may succeed later are retried, and when Kafka requires the transaction to be aborted, the callback runs again, up to three attempts. Use `TransactionWithAttempts` for another number.

## Consuming messages

A consumer is a type with a `Handle` method and a `ConsumerOptions` method, the counterpart of the consumer classes of the PHP package. Keep them in a `consumers` package, and list them in `consumers.All`:

```go
package consumers

import (
	"context"
	"time"

	"github.com/mateusjunges/laravel-kafka-go"
	"go.laravel.com/model"

	"app/models"
)

var All = []kafka.Definition{
	StoreOrder{},
}

type StoreOrder struct{}

func (StoreOrder) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{
		Topics:  []string{"orders"},
		Group:   "orders",
		Retries: 3,
		Backoff: []time.Duration{time.Second, 5 * time.Second},
		DLQ:     true,
	}
}

func (StoreOrder) Handle(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
	order, err := kafka.BodyAs[models.Order](message)
	if err != nil {
		return err
	}

	return model.Create(ctx, &order)
}
```

Run it by its name, which is its type's name in kebab case unless `ConsumerOptions.Name` sets one:

```shell
laravel kafka:consume store-order
laravel kafka:consume store-order --max-messages=100 --max-time=3600 --stop-when-empty
laravel kafka:consumers
```

The command stops cleanly on Ctrl+C and `SIGTERM`: the consumer finishes the message it handles, stores its offset and leaves its consumer group. Run `laravel kafka:restart-consumers` after a deploy to stop every running consumer once it finishes its current message, so your process manager starts it again with the new code, or `laravel kafka:restart-consumers store-order` to restart only that one. The signal is stored in the default cache store, under the same keys as the PHP package, so use a store every server shares.

| `KafkaConsumer` method in PHP | `ConsumerOptions` field |
| --- | --- |
| `name()` | `Name` |
| `topics()` | `Topics` |
| `connection()` | `Connection` |
| `group()` | `Group` |
| `retries()`, `backoff()` | `Retries`, `Backoff` |
| `dlq()` | `DLQ: true`, or `DLQTopic: "orders-dlq"` |
| `skipFailedMessages()` | `SkipFailedMessages` |
| `middleware()` | `Middleware` |
| `failed()` | a `Failed(ctx, message, err)` method |
| `configure()` | a `Configure(builder *kafka.ConsumerBuilder)` method |

The handler receives the consumed message, with its `Topic`, `Partition`, `Offset`, `Timestamp`, `Key`, `Headers`, raw `Payload`, deserialized `Body` and `Attempts`. `kafka.BodyAs[T]` reads the body into a type of your own.

### Consumers built in code

`kafka.NewConsumer` starts a consumer builder with every option of the PHP builder, and `kafka.ConsumerFor(consumers.StoreOrder{})` starts one from a definition:

```go
consumer, err := kafka.NewConsumer("orders").
	WithGroupID("orders").
	WithHandler(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		return store(ctx, message)
	}).
	RetryFailedMessages(3, time.Second).
	WithDLQ().
	Build(ctx)
if err != nil {
	return err
}

return consumer.Consume(ctx)
```

| PHP builder | Go builder |
| --- | --- |
| `withHandler()` | `WithHandler(func)`, or `UsingHandler(handler)` |
| `subscribe()`, `withBrokers()`, `withGroupId()` | `Subscribe`, `WithBrokers`, `WithGroupID` |
| `stopAfterMessages()`, `stopAfterSeconds()`, `stopWhenEmpty()` | `StopAfterMessages`, `StopAfter(time.Duration)`, `StopWhenEmpty` |
| `withDlq()` | `WithDLQ()`, or `WithDLQTopic(topic)` |
| `skipFailedMessages()` | `SkipFailedMessages()`, or `SkipFailedMessagesWhen(func(error) bool)` |
| `retryFailedMessages($times, $backoff, $when)` | `RetryFailedMessages(times, backoff...)`, or `RetryFailedMessagesWhen(times, when, backoff...)` |
| `withMiddleware()` | `WithMiddleware(middleware...)` |
| `withAutoCommit()`, `withManualCommit()` | `WithAutoCommit`, `WithManualCommit` |
| `withOption()`, `withOptions()`, `withRebalanceStrategy()` | `WithOption`, `WithOptions`, `WithRebalanceStrategy` |
| `withSasl()` | `WithSASL(username, password, mechanism)`, and `WithSecurityProtocol` |
| `usingDeserializer()`, `usingCommitterFactory()` | `UsingDeserializer`, `UsingCommitter` |
| `beforeConsuming()`, `afterConsuming()`, `onStopConsuming()` | `BeforeConsuming`, `AfterConsuming`, `OnStopConsuming` |
| `onMessageFailed()` | `OnMessageFailed` |
| `assignPartitions()` | `AssignPartitions(kafka.Partition("orders", 0).At(10))` |
| `onPartitionsAssigned()`, `onPartitionsRevoked()`, `resolveOffsetsUsing()` | `OnPartitionsAssigned`, `OnPartitionsRevoked`, `ResolveOffsetsUsing` |
| `withName()` | `WithName` |

Topics starting with `^` are regular expressions. Inside a handler, the consumer commits offsets (`Commit`, `CommitMessage`, `CommitOffsets`), pauses and resumes partitions (`Pause`, `Resume`), and stops (`StopConsuming`).

### Failed messages

A message whose handler returns an error, or panics, is retried as many times as its retries allow, waiting its backoff between attempts. A message that still fails goes to the dead letter queue when the consumer has one, with headers describing the error (`kafka_throwable_message`, `kafka_throwable_code` and `kafka_throwable_class_name`, plus the ones of an error implementing `DLQHeaders() map[string]string`). Without a dead letter queue, the consumer stops and `Consume` returns a `*kafka.StoppedOnFailureError`, leaving the offset of the message uncommitted, so it is consumed again once the consumer restarts. Call `SkipFailedMessages` to skip failed messages instead. Failed messages are reported through the application's error handler.

### Middleware

Middleware wrap the handling of each message, in the order they are added. Register middleware every consumer runs, before its own, with `Config.ConsumerMiddleware`, and change every consumer builder with `Config.ConfigureConsumers`:

```go
func LogOffsets(ctx context.Context, message *kafka.ConsumerMessage, next kafka.Next) error {
	slog.InfoContext(ctx, "Handling a message.", "topic", message.Topic, "offset", message.Offset)

	return next(ctx, message)
}
```

### Consumer lag

```go
lags, err := kafka.Use("").Lag(ctx, "orders", "orders", "payments")
```

returns, for each partition, the offset the group committed, the watermarks and the lag, without joining the group.

## Events

The package dispatches the events of the PHP package through the application's event dispatcher, so listeners registered with `laravel.Listen` receive them and `eventtest` records them: `PublishingMessage`, `MessagePublished`, `MessageDelivered`, `MessageDeliveryFailed`, `CouldNotPublishMessage`, `ConsumerStarting`, `ConsumerStopped`, `StartedConsumingMessage`, `MessageConsumed`, `RetryingMessage`, `MessageFailed`, `MessageSkipped`, `MessageSentToDLQ`, `PartitionsAssigned`, `PartitionsRevoked`, `OffsetsCommitted`, `OffsetCommitFailed`, `KafkaErrorOccurred` and `StatisticsReported`.

```go
var All = []laravel.Listener{
	laravel.Listen(func(ctx context.Context, e kafka.MessageSentToDLQ) error {
		slog.WarnContext(ctx, "A message went to the dead letter queue.", "topic", e.Topic, "error", e.Err)

		return nil
	}),
}
```

## Testing

`kafkatest.New` installs a fake in the application under test. Published messages are recorded instead of being sent, and every connection is faked, including the ones that aren't configured, so tests don't need Kafka:

```go
func TestOrdersArePublished(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client)

	client.Post("/orders", url.Values{"total": {"2500"}}).AssertRedirect("/orders")

	published.
		AssertPublishedOn("orders", func(m *kafka.Message) bool { return m.Key() == "1" }).
		AssertPublishedTimes(1).
		AssertNothingPublishedOn("payments")
}
```

Every assertion takes optional match functions, and `kafkatest.Like(message)` matches the messages with the same key, headers and body, ignoring their ids, as the PHP assertions do:

| PHP | Go |
| --- | --- |
| `assertPublished($message, $callback)` | `AssertPublished(kafkatest.Like(message), callback)` |
| `assertPublishedTimes(2, ...)` | `AssertPublishedTimes(2, ...)` |
| `assertPublishedOn('orders', ...)` | `AssertPublishedOn("orders", ...)` |
| `assertPublishedOnTimes('orders', 2, ...)` | `AssertPublishedOnTimes("orders", 2, ...)` |
| `assertNotPublished(...)` | `AssertNotPublished(...)` |
| `assertNothingPublished()`, `assertNothingPublishedOn('orders')` | `AssertNothingPublished()`, `AssertNothingPublishedOn("orders")` |

Faked consumers handle the messages given to `ShouldReceiveMessages`, through their middleware, retries, failure callbacks, dead letter queue (which only dispatches `MessageSentToDLQ`) and stopping on failure, like real ones:

```go
func TestOrdersAreStored(t *testing.T) {
	client := tests.New(t)
	kafkatest.New(t, client).ShouldReceiveMessages(
		&kafka.ConsumerMessage{Topic: "orders", Body: map[string]any{"id": 1, "total": 2500}},
	)

	client.Command("kafka:consume store-order").AssertSuccessful()

	client.AssertDatabaseHas("orders", db.Values{"id": 1})
}
```

## Differences with the PHP package

The [migration guide](docs/migrating-from-the-php-package.md) maps the PHP API to the Go one, and lists the places where the packages differ.

## Running the tests

```shell
go test -race ./...
```

The tests run against the mock cluster of librdkafka, in process, so they need no broker.

## License

The MIT License (MIT). See [LICENSE](LICENSE) for more information.
