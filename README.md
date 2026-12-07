# Laravel Kafka for Go

Produce and consume Kafka messages in [Laravel for Go](https://laravel.com/go) applications, with the fluent API of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) PHP package v3. The package talks to Kafka through librdkafka, using [confluent-kafka-go](https://github.com/confluentinc/confluent-kafka-go), so every librdkafka option you used in PHP works the same way here.

## Installation

```shell
go get github.com/mateusjunges/laravel-kafka-go
```

The package needs Go 1.27 or newer, and cgo. confluent-kafka-go ships librdkafka prebuilt for Linux and macOS, so there is nothing else to install.

List the package in `bootstrap/app.go`. It reads the `KAFKA_*` variables of your environment (`.env` included) into a `default` connection, and adds the `kafka:consume`, `kafka:consumers`, `kafka:restart-consumers` and `make:kafka-consumer` commands:

```go
func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			kafka.New(func(cfg *kafka.Config, env *config.Env) {
				cfg.Consumers = consumers.All
			}),
		},
		// ...
	}
}
```

## Producing messages

`kafka.Publish` takes the topic, and `Send` queues the message on the producer of the connection, which delivers it in the background:

```go
err := kafka.Publish("orders").
	WithKey("42").
	WithHeader("source", "checkout").
	WithBody(map[string]any{"id": 42, "status": "paid"}).
	Send(r)
```

Queued messages are flushed every second while the server, queue workers and consumers run, when they shut down, before a consumer stores the offset of a message, and when you call `kafka.Flush(ctx)`. In a one off command, call `kafka.Flush(ctx)` before returning, or publish with `kafka.PublishSync`, which waits for the delivery of the message. Publish through another connection with `kafka.Use("analytics").Publish("page-views")`.

## Consuming messages

Create a consumer with `make:kafka-consumer`, which writes it to `consumers/store_order.go` and lists it in `consumers.All`:

```shell
laravel make:kafka-consumer StoreOrder
```

A consumer is a type with a `ConsumerOptions` method, returning its settings, and a `Handle` method, receiving each message:

```go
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

Run it by its name:

```shell
laravel kafka:consume store-order
```

The command prints a line for each message, as `queue:work` prints each job, and stops cleanly on Ctrl+C and `SIGTERM` once it handled the current message. It also takes `--max-messages`, `--max-time` and `--stop-when-empty`. Run `kafka:restart-consumers` after a deploy to stop every running consumer once it finishes its current message.

A message that still fails after its retries goes to the dead letter queue when the consumer has one. Without one, the consumer stops, and the message is consumed again once it is restarted. Set `SkipFailedMessages` to skip failed messages instead.

You can also build consumers in code, with every option of the PHP package, such as middleware, manual commits and partition callbacks:

```go
consumer, err := kafka.NewConsumer("orders").
	WithGroupID("orders").
	WithHandler(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		return store(ctx, message)
	}).
	WithDLQ().
	Build(ctx)
if err != nil {
	return err
}

return consumer.Consume(ctx)
```

## Testing

`kafkatest.New` fakes every connection of the application under test. Published messages are recorded instead of being sent, and consumers handle the messages you give the fake, going through retries, the failure callbacks, the dead letter queue and stopping on failure like real ones:

```go
func TestOrdersArePublished(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client)

	client.Post("/orders", url.Values{"total": {"2500"}}).AssertRedirect("/orders")

	published.
		AssertPublishedOn("orders").
		AssertPublishedTimes(1).
		AssertNothingPublishedOn("payments")
}

func TestOrdersAreConsumed(t *testing.T) {
	client := tests.New(t)
	kafkatest.New(t, client).ShouldReceiveMessages(
		&kafka.ConsumerMessage{Topic: "orders", Body: map[string]any{"id": 1}},
	)

	client.Command("kafka:consume store-order").AssertSuccessful()
}
```

The package's events, such as `MessagePublished` and `MessageConsumed`, go through the application's event dispatcher, so `eventtest` asserts them.

## Documentation

The [documentation](docs) covers every feature, and [migrating from the PHP package](docs/migrating-from-the-php-package.md) lists the differences with the PHP package.

## Running the tests

```shell
go test -race ./...
```

The tests run against the mock cluster of librdkafka, in process, so they need no broker. `docker compose up -d` starts a broker on `localhost:9092` to try the package with.

## License

The MIT License (MIT). See [LICENSE](LICENSE) for more information.
