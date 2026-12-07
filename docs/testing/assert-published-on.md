---
title: Assert published On
weight: 3
---

If you want to assert that a message was published in a specific kafka topic, you can use the `AssertPublishedOn` method:

```go
func TestWithSpecificTopic(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client)

	pending := kafka.Publish("some-kafka-topic").
		WithHeaders(map[string]string{"key": "value"}).
		WithBody(map[string]any{"key": "value"})

	if err := pending.Send(client.Context()); err != nil {
		t.Fatal(err)
	}

	published.AssertPublishedOn("some-kafka-topic", kafkatest.Like(pending.Message()))

	// Or:
	published.AssertPublishedOn("some-kafka-topic")
}
```

You can also pass a function, which receives each message published on the topic and returns whether it matches:

```go
func TestWithSpecificTopic(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client)

	pending := kafka.Publish("some-kafka-topic").
		WithHeaders(map[string]string{"key": "value"}).
		WithBody(map[string]any{"key": "value"})

	if err := pending.Send(client.Context()); err != nil {
		t.Fatal(err)
	}

	published.AssertPublishedOn("some-kafka-topic", func(m *kafka.Message) bool {
		value, _ := m.Header("key")

		return value == "value"
	})

	// The expected message and a function can also be combined, a message must match both:
	published.AssertPublishedOn("some-kafka-topic", kafkatest.Like(pending.Message()), func(m *kafka.Message) bool {
		value, _ := m.Header("key")

		return value == "value"
	})
}
```
