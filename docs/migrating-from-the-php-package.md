---
title: Migrating from the PHP package
weight: 6
---

This package follows the API of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) v3 closely, so most of the PHP documentation applies once you translate the names. This page maps the v3 PHP API to the Go one, and lists the places where the Go package differs. If your PHP application still uses v2, read the [v3 upgrade guide](https://github.com/mateusjunges/laravel-kafka/blob/master/docs/upgrade-guide.md) first: the Go package has the v3 behavior, such as named connections, asynchronous publishing and consumers that stop on failed messages.

## Names

The `Kafka` facade becomes the functions of the package, which you import as `kafka`. Laravel for Go keeps no application state in globals, so the functions that talk to Kafka take the application's context: the request `r` in a handler, or the `ctx` a job, listener or command receives. Builders don't need it, and their last call does, as Laravel's own builders do:

```go
// PHP: Kafka::publish('orders')->withKey('42')->withBody($order)->send();
err := kafka.Publish("orders").WithKey("42").WithBody(order).Send(ctx)
```

Methods are written in Go's style: `withKey` becomes `WithKey`, `withDlq` becomes `WithDLQ`, and getters drop the `get` prefix, so `getBody()` becomes the `Body` field of a consumed message, and `getMessageIdentifier()` becomes `ID()`. Errors are returned instead of thrown.

| PHP v3 | Go |
| --- | --- |
| `Kafka::publish('orders')` | `kafka.Publish("orders")` |
| `Kafka::publishSync('orders')` | `kafka.PublishSync("orders")` |
| `Kafka::flush()` | `kafka.Flush(ctx)` |
| `Kafka::connection('analytics')` | `kafka.Use("analytics")` |
| `Kafka::connection()->producer()` | `kafka.Use("").Producer(ctx)` |
| `Kafka::transaction($callback)` | `kafka.Transaction(ctx, callback)` |
| `Kafka::transaction($callback, attempts: 5)` | `kafka.TransactionWithAttempts(ctx, 5, callback)` |
| `Kafka::connection('payments')->transaction($callback, attempts: 5)` | `kafka.Use("payments").TransactionWithAttempts(ctx, 5, callback)` |
| `Kafka::lag('orders', ['orders'])` | `kafka.Lag(ctx, "orders", "orders")` |
| `Kafka::connection('analytics')->lag('orders', ['orders'])` | `kafka.Use("analytics").Lag(ctx, "orders", "orders")` |
| `Kafka::consumer(['orders'])` | `kafka.NewConsumer("orders")` |
| `Kafka::connection('analytics')->consumer(['page-views'])` | `kafka.Use("analytics").Consumer("page-views")` |
| `Kafka::consumerFor(OrdersConsumer::class)` | `kafka.ConsumerFor(consumers.Orders{})` |
| `Kafka::consumerMiddleware(...)` | `Config.ConsumerMiddleware` |
| `Kafka::configureConsumersUsing(...)` | `Config.ConfigureConsumers` |
| `->withHandler(fn ($message, $consumer) => ...)` | `.WithHandlerFunc(func(ctx, message, consumer) error { ... })` |
| `->withHandler(new OrderHandler)` | `.WithHandler(OrderHandler{})`, with a type implementing `kafka.Handler` |
| `->withCommitterFactory($factory)` | `.CreateCommitterUsing(func(client *ckafka.Consumer) kafka.Committer { ... })` |
| `->build()->consume()` | `.Build(ctx)`, then `consumer.Consume(ctx)` |
| `new Message(...)` | `kafka.NewMessage()` and its `With` methods |
| `php artisan kafka:consume OrdersConsumer` | `laravel kafka:consume orders` |
| `php artisan kafka:restart` (`kafka:restart-consumers` before v3) | `laravel kafka:restart` |
| `php artisan make:kafka-consumer OrdersConsumer` | `laravel make:kafka-consumer Orders` |
| `Kafka::fake()` | `kafkatest.New(t, client)` |
| `Kafka::shouldReceiveMessages([...])` | `ShouldReceiveMessages(...)` on the fake |

## Configuration

There is no `config/kafka.php` file. The package reads the same environment variables into a `default` connection (the PHP package renamed `MESSAGE_ID_KEY` and `KAFKA_MECHANISMS` to `KAFKA_MESSAGE_ID_KEY` and `KAFKA_MECHANISM`, so rename them if your application still sets the old ones), and the functions given to `kafka.New` change the settings in code, as an application changes Laravel's configuration in `Configure`. The keys of the configuration file map to fields of `kafka.Config` and `kafka.ConnectionConfig`:

| `config/kafka.php` | Go |
| --- | --- |
| `default` | `Config.Default` |
| `connections` | `Config.Connections`, a map of `kafka.ConnectionConfig`, with `kafka.NewConnectionConfig(brokers)` for the defaults |
| `connections.*.brokers`, `security_protocol`, `sasl`, `options` | `Brokers`, `SecurityProtocol`, `SASL`, `Options` |
| `connections.*.producer.flush_timeout_ms`, `flush_retries`, `flush_retry_sleep_ms` | `Producer.FlushTimeout`, `Producer.FlushRetries`, `Producer.FlushRetrySleep`, as durations |
| `connections.*.producer.transaction_timeout_ms` | `Producer.TransactionTimeout`, a duration, 30 seconds unless set |
| `connections.*.producer.serializer`, `options` | `Producer.Serializer`, an instance, and `Producer.Options` |
| `connections.*.consumer.group_id`, `auto_commit`, `timeout_ms` | `Consumer.GroupID`, `Consumer.AutoCommit`, `Consumer.Timeout` |
| `connections.*.consumer.deserializer`, `options` | `Consumer.Deserializer`, an instance, and `Consumer.Options` |
| `cache_store` | `Config.CacheStore`, the default cache store unless set |
| `message_id_key` | `Config.MessageIDKey` |

The configuration is checked when the application starts, so a connection without brokers, or a default connection that doesn't exist, stops the application before it serves a request, instead of failing on the first message.

The callbacks registered with `onDeliveryReport()`, `onError()`, `onLog()` and `onStatistics()` on a connection become the `OnDeliveryReport`, `OnError`, `OnLog` and `OnStatistics` fields of its configuration.

## Publishing messages

`kafka.Publish` queues the message on the connection's producer, like v3 does, and `kafka.PublishSync` waits until Kafka acknowledges that message, returning its delivery error. PHP flushes queued messages when the application terminates. Laravel for Go applications are long running processes, so the package flushes them every second instead, with a tick that runs in the server, in queue workers and in `kafka:consume`, and once more when they shut down. It also flushes before a consumer stores the offset of a message, and when you call `kafka.Flush(ctx)`. A one off command doesn't run ticks, so call `kafka.Flush(ctx)` before returning, or publish with `PublishSync`.

Message keys and header values are strings. Bodies are any value the serializer accepts, as JSON by default, and a nil body is published as an empty payload, a tombstone, where PHP publishes `[]`.

After a fatal error, like being fenced off by a newer transactional producer, the connection replaces its producer, as v3 does, and the producer's `HasFatalError()` matches `hasFatalError()`. Where v3 throws a `TransactionFatalErrorException`, `Transaction` returns the error librdkafka reported, as it does for every other transaction error, and the producer's `HasFatalError()` then returns true. A nested transaction returns `kafka.ErrNestedTransaction` instead of throwing a `LogicException`. Publishing through a connection with a `transactional.id` outside of `Transaction` returns a `*kafka.TransactionRequiredError` where v3 throws a `TransactionRequired` exception, with faked connections as well, and `ConnectionConfig.Transactional()` matches `isTransactional()`.

Initializing, committing and aborting transactions wait for up to `Producer.TransactionTimeout`, 30 seconds by default, like `producer.transaction_timeout_ms` in v3. The producer has no `beginTransaction()`, `commitTransaction()` or `abortTransaction()` methods with a `$timeoutInMilliseconds` argument: give the context passed to `Transaction` a deadline instead, which bounds every call when it is earlier. Where v3 throws a `TransactionShouldBeRetriedException` after a commit timed out on every attempt, `Transaction` returns the retriable timeout, and the connection replaces its producer in that case, as v3 does.

`PendingMessage::getMessage()` becomes `Message()`. To know the id of a message before publishing it, build it with `kafka.NewMessage()` and give it to `WithMessage`.

## Consumer classes become definitions

A PHP consumer class extends `KafkaConsumer`. Here, a consumer is a type with a `Handle` method and a `ConsumerOptions` method, listed in the `All` list of your `consumers` package, which you give to `Config.Consumers`. There is no discovery: `make:kafka-consumer` writes the consumer and adds it to the list, as `make:command` and `make:job` do for commands and jobs. A consumer's name defaults to its type's name in kebab case, such as `store-order` for `StoreOrder`, where PHP uses the class name.

| `KafkaConsumer` method | Go |
| --- | --- |
| `topics()`, `connection()`, `group()`, `tries()`, `backoff()`, `middleware()`, `name()` | The `Topics`, `Connection`, `Group`, `Tries`, `Backoff`, `Middleware` and `Name` fields of `ConsumerOptions`. `Tries` counts every attempt, including the first one, like `tries()`, and `Backoff` holds `time.Duration` values rather than seconds |
| `dlq()` | The `DLQ` field, such as `DLQ: "orders-dlq"`. To name the dead letter queue after the first topic, call `builder.WithDLQ()` from a `Configure` method |
| `failed()` | A `Failed(ctx, message, err) error` method, whose error is reported, as for a queued job |
| `shouldSkipFailedMessage($exception)` | A `ShouldSkipFailedMessage(err error) bool` method |
| `configure()` | A `Configure(builder *kafka.ConsumerBuilder)` method |

Handlers return an error instead of throwing, and receive the context first:

```go
func (StoreOrder) Handle(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error
```

A middleware is a function receiving the context, the message and the next step:

```go
func(ctx context.Context, message *kafka.ConsumerMessage, next kafka.Next) error
```

`kafka:consume` stops the way `queue:work` does: Ctrl+C and `SIGTERM` end the command's context, and the consumer stops once it handled the current message, with the `signal` stop reason. The handler receives a context that doesn't end with the command's, so the message is handled to the end, as queue workers finish their running jobs. `Consume(ctx)` behaves the same when you run a consumer yourself. The command prints a line for each message it handles, as `queue:work` prints each job.

`stopAfterSeconds(seconds)` becomes `StopAfter(duration)`. As in the PHP package, the limits must be at least 1 message and a positive time: `Build` returns an error naming the method and the value otherwise, where builder methods throw in PHP. The limits and `ConsumedMessagesCount()` are counted again on each call to `Consume`, and the `--max-messages` and `--max-time` options of `kafka:consume` fail unless they are a whole number of at least 1.

`stopWhenEmpty()` stops once every assigned partition was read up to its high watermark, rather than on the first poll that times out once partitions are assigned, so a slow fetch doesn't stop the consumer early.

## Failed messages are reported

Failed messages are reported through the application's error handler, which logs them, and retries are logged as warnings. There is no `Logger` contract: configure what is logged, and where, with the application's log channels and `slog` handlers.

Messages sent to the dead letter queue carry the same headers as in the PHP package, so dead letters of Go and PHP consumers can be read the same way. The constants of `Junges\Kafka\Consumers\DeadLetterHeaders` become constants of the `kafka` package, such as `kafka.DLQHeaderOriginalTopic` for `ORIGINAL_TOPIC`, and the exception headers are named after errors, so `EXCEPTION_CLASS` becomes `kafka.DLQHeaderErrorType`. The class of the exception is the type of the error, and its code the librdkafka error code. An error adds headers of its own by implementing the `kafka.DLQHeaders` interface, as PHP exceptions implement `ContextAware`. See [configuring a dead letter queue](/consuming-messages/configuring-consumer-options#configuring-a-dead-letter-queue).

## Committing offsets

`commit()` becomes `Commit(ctx)`, `CommitMessage(ctx, message)` and `CommitOffsets(ctx, offsets)`. There is no `commitAsync()`, because confluent-kafka-go only commits synchronously. A custom committer implements `kafka.Committer`, and `CreateCommitterUsing` takes the function that creates it from the librdkafka consumer.

## Testing

`Kafka::fake()` becomes `kafkatest.New(t, client)`. The fake belongs to the application `client` tests, so tests running in parallel don't share it, and there is nothing to restore. The assertions take match functions instead of an expected message and a callback, and `kafkatest.Like(message)` builds the function that compares a message as PHP does, ignoring its id:

```go
published.AssertPublishedOn("orders", kafkatest.Like(expected), func(m *kafka.Message) bool {
	return m.Partition() == kafka.PartitionAny
})
```

As in the PHP package, the messages faked consumers send to the dead letter queue are recorded as published, with the body of the consumed message, so `AssertPublishedOn("orders-dlq")` sees them.

## Events

The events keep the names of the PHP package, in the `kafka` package instead of `Junges\Kafka\Events`, so `PublishingFailed` and `ConsumingMessage` are `kafka.PublishingFailed` and `kafka.ConsumingMessage`. `MessageSentToDlq` becomes `kafka.MessageSentToDLQ`, like `WithDLQ`, and the `$throwable` property of the events becomes their `Err` field. They are dispatched through the application's event dispatcher, see [events](/advanced-usage/events).

## Not ported

The Avro serializers and schema registry of the PHP package aren't part of this package yet. confluent-kafka-go's `schemaregistry` packages can back a `kafka.Serializer` and a `kafka.Deserializer` of your own.

The PHP `onOAuthBearerTokenRefresh` callback has no equivalent. librdkafka can fetch OAUTHBEARER tokens itself with its OIDC support, configured with plain options (`sasl.mechanisms=OAUTHBEARER`, `sasl.oauthbearer.method=oidc` and the `sasl.oauthbearer.*` options) on the connection.

Laravel Telescope doesn't exist for Go, so the page about disabling it for consumers has no equivalent.

Values memoized with `laravel.Once` inside a handler are remembered for the whole run of `kafka:consume`, not for each message, because a package can't start a new unit of work for each message the way queue workers do for each job.
