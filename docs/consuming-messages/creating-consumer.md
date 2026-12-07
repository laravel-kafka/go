---
title: Creating a kafka consumer
weight: 1
---

If your application needs to read messages from a Kafka topic, you must create a consumer, subscribe to the appropriate topics and start receiving messages.

To create a consumer using this package you can use the `kafka.NewConsumer` function:

```go
consumer := kafka.NewConsumer()
```

It also accepts the `topics` the consumer should consume, and the consumer group can be set with `WithGroupID`. When no group id is given, the one defined in the connection configuration is used:

```go
consumer := kafka.NewConsumer("topic-1", "topic-2").WithGroupID("group-id")
```

The consumer uses the brokers, authentication and options of the default connection. To consume from another connection, use the `Consumer` method of the connection returned by `kafka.Use`:

```go
consumer := kafka.Use("analytics").Consumer("topic-1")
```

These functions return a `*kafka.ConsumerBuilder`, which you use to configure your consumer. Nothing talks to Kafka until you call `Build` with the application's context, so you can configure a builder anywhere and keep it in a variable.

Consumers can also be defined as types and run with the `kafka:consume` command. See [consumer classes](/consuming-messages/class-structure) for details.
