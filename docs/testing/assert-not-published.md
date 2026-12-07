---
title: Assert not published
weight: 4
---

To assert that a given message was not published, use the `AssertNotPublished` method. Like `AssertPublished`, it takes functions matching the messages, such as `kafkatest.Like` or one of your own, and at least one of them:

```go
func TestCancelledOrdersAreNotPublished(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client)

	client.Post("/orders/1/cancel", nil)

	published.AssertNotPublished(func(m *kafka.Message) bool {
		return m.Topic() == "orders" && m.Body().(map[string]any)["id"] == 1
	})
}
```

To assert that nothing was published on a topic, use the `AssertNothingPublishedOn` method:

```go
published.AssertNothingPublishedOn("orders")
```
