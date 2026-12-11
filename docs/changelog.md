---
title: Changelog
weight: 5
---

All notable changes to Laravel Kafka for Go are documented on this page.

## Unreleased

`StopAfterMessages` and `StopAfter` now make `Build` return an error naming the method and the value for a limit below 1 message or a time that isn't positive. A message limit of `0` used to stop the consumer before it handled anything, a negative one meant no limit, and a time limit of `0` or less was silently ignored. The `--max-messages` and `--max-time` options of `kafka:consume` now fail with an error naming the option and the value unless they are a whole number of at least 1, where `0` and negative values used to be ignored. The message limit and `ConsumedMessagesCount` are counted again on each call to `Consume`, in real and faked consumers, instead of from when the consumer was built, so a consumer that reached its limit stops after the same number of messages when it consumes again.

The `Retries` field of `ConsumerOptions` is replaced by `Tries`, which follows the conventions of queued jobs. It counts every attempt including the first one, like the `Tries` of `queue.Options`, so the last attempt is the one where the `Attempts` of the message equal `Tries`, and `0` or `1` handle a message once without retrying it. A consumer with `Retries: 3` now sets `Tries: 4`. A negative `Tries` makes `Build` fail. `Backoff` keeps its meaning, which already matched the `Backoff` of a queued job: each retry uses the next entry, and the last one repeats. `RetryFailedMessages` on the consumer builder still takes the number of retries.

The `SkipFailedMessages` field of `ConsumerOptions` is replaced by an optional `ShouldSkipFailedMessage(err error) bool` method on consumer definitions, described by the `Skipper` interface, like the `shouldSkipFailedMessage` method of PHP consumer classes. It receives the error that made the message fail, so a definition can skip only some failures without calling `SkipFailedMessagesWhen` from its `Configure` method. It is asked once per failed message, after its retries are used, and isn't asked when the message is sent to a dead letter queue. A definition with `SkipFailedMessages: true` now has a `ShouldSkipFailedMessage` method returning `true`. The `SkipFailedMessages` and `SkipFailedMessagesWhen` methods of the consumer builder are unchanged.

The `DLQ` field of `ConsumerOptions` is now the dead letter queue topic, a string, and the `DLQTopic` field is removed, like the `dlq` method of PHP consumer classes, which returns the topic or `null`. `DLQ: true` used to name the dead letter queue after the first topic followed by `-dlq`, which didn't show which topic failed messages go to and depended on the order of `Topics`. A definition with `DLQ: true` should set `DLQ: "orders-dlq"` instead, or call `builder.WithDLQ()` from its `Configure` method to keep the default name, and a definition with `DLQTopic` should move its topic to `DLQ`. `WithDLQTopic` now makes `Build` return an error for a blank topic, empty or made of spaces, both on the builder and through the `DLQ` field, where it used to be accepted and only failed once a message failed and couldn't be published to the dead letter queue.

The builder methods follow one naming convention, like the PHP package: `With` methods set a value, `On` methods register an event callback, and `Using` methods register a function that computes something. `UsingHandler`, `UsingDeserializer` and `UsingSerializer` (on pending messages) were renamed to `WithHandler`, `WithDeserializer` and `WithSerializer`. `WithHandler` now takes a `kafka.Handler`, and the function it took is given to `WithHandlerFunc` instead. `UsingCommitter` was renamed to `CreateCommitterUsing`, as it receives the function that creates the committer. `WithManualCommit` was removed, as it was the same as `WithAutoCommit(false)`.

The event names follow the PHP package too. `CouldNotPublishMessage` was renamed to `PublishingFailed`, so it no longer shares its name with the `CouldNotPublishError` error, and `StartedConsumingMessage` was renamed to `ConsumingMessage`, pairing with `MessageConsumed` as `PublishingMessage` pairs with `MessagePublished`.

Failures are reported once. A message `kafka.PublishSync` could not deliver is no longer logged, since `Send` returns its error. When a failed message stops the consumer, `kafka:consume` prints the error and exits with status 1 without reporting it a second time, as the consumer already reported the failed message.

## v0.1.0 (2026-12-09)

The first release of the Go port of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka). It follows the API of the PHP package v3 and the conventions of [Laravel for Go](https://laravel.com/go) 0.2, and requires Go 1.27.

`kafka.New` installs the package in an application. It reads the `default` connection from the same `KAFKA_*` variables as the PHP package, takes functions that change the configuration in code, refuses to start the application when the configuration is invalid, and registers the `kafka:consume`, `kafka:consumers`, `kafka:restart-consumers` and `make:kafka-consumer` commands and the `kafka:flush` tick.

Messages are published with `kafka.Publish` and `kafka.PublishSync`, on the default connection or on another one with `kafka.Use`. Each connection has a single producer, flushed every second, on shutdown, before a consumer stores an offset, and with `kafka.Flush`. Pending messages have `WithKey`, `WithBody`, `WithHeaders`, `WithHeader`, `WithMessage`, `OnPartition`, `UsingSerializer` and `When`, and every message gets its id when it is created. Connections run transactions with retries, report the lag of consumer groups, and take delivery report, error, log and statistics callbacks.

Consumers are types with `Handle` and `ConsumerOptions` methods, listed in `Config.Consumers`, with optional `Failed` and `Configure` methods. `kafka.NewConsumer` builds consumers in code, with names, middleware, dead letter queues, failed message retries with backoffs, skipping failed messages, failure callbacks, manual commits and custom committers, partition assignment, partition callbacks and offset resolvers, rebalance strategies, limits, and pausing and resuming partitions. A failed message stops the consumer, unless it goes to a dead letter queue or failed messages are skipped.

The events of the PHP package are dispatched through the application's event dispatcher. `kafkatest.New` fakes every connection of an application, with the assertions of the PHP package, and faked consumers run the whole failure pipeline.
