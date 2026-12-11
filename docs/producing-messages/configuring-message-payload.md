---
title: Configuring message payload
weight: 3
---

A Kafka message has a body, headers and a key. All of them can be configured on the pending message returned by the `kafka.Publish` function, and sent with the `Send` method.

### Configuring the message body

Use the `WithBody` method to set the body of the message. With the default JSON serializer, any value `encoding/json` accepts is encoded as JSON, such as a map or a struct of your own:

```go
err := kafka.Publish("orders").
	WithBody(map[string]any{
		"id":      1,
		"status":  "paid",
		"paid_at": date.Now(ctx).Format(time.RFC3339),
	}).
	Send(ctx)
```

A `nil` body is published as an empty payload, a tombstone, which compacted topics use to delete a key.

### Configuring message headers

Use the `WithHeaders` method to set all the headers, and the `WithHeader` method to set a single one. Header values are strings:

```go
err := kafka.Publish("orders").
	WithHeaders(map[string]string{"source": "checkout"}).
	WithHeader("tenant", "acme").
	WithBody(map[string]any{"id": 1}).
	Send(ctx)
```

### Using Kafka keys

In Kafka, keys determine the partition a message is appended to. Messages with the same key are appended to the same partition, so they are consumed in the order they were published. Use the `WithKey` method to set the key of your message:

```go
err := kafka.Publish("orders").
	WithKey(strconv.FormatInt(order.ID, 10)).
	WithBody(order).
	Send(ctx)
```

To choose the partition yourself instead, use the `OnPartition` method.

### Using message objects

The `WithMessage` method sets the entire message, and it accepts a `*kafka.Message`, which you build with `kafka.NewMessage()`. The key, headers and body set with the other methods are applied on top of it, whether they are called before or after `WithMessage`, and the given message itself is not modified:

```go
message := kafka.NewMessage().
	WithHeaders(map[string]string{"header-key": "header-value"}).
	WithBody(map[string]any{"key": "value"}).
	WithKey("kafka key here")

err := kafka.Publish("topic").WithMessage(message).Send(ctx)
```

### Message ids

Every message gets a unique id when it is created, sent in the `laravel-kafka::message-id` header. The id stays the same for the whole life of the message: it is sent to Kafka, and it is available in the [events](/advanced-usage/events) dispatched while the message is published and consumed. Use the `ID` method of the message to get it:

```go
pending := kafka.Publish("orders").WithBody(map[string]any{"id": 1})
id := pending.Message().ID()

err := pending.Send(ctx)
```

To use your own id, for instance one that already identifies the operation in your application, set it with the `WithID` method of the message:

```go
err := kafka.Publish("orders").
	WithMessage(kafka.NewMessage().WithID(operationID)).
	WithBody(map[string]any{"id": 1}).
	Send(ctx)
```

Setting the header yourself works too, as it does in the PHP package:

```go
err := kafka.Publish("orders").
	WithHeader("laravel-kafka::message-id", operationID).
	WithBody(map[string]any{"id": 1}).
	Send(ctx)
```

Consumed messages keep the id they were published with. When a consumed message has no id, for instance because it was published by another application, the consumer gives it a new one. The name of the header can be changed with the `MessageIDKey` field of the configuration, or the `KAFKA_MESSAGE_ID_KEY` environment variable.
