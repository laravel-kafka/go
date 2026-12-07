---
title: Assert published times
weight: 5
---

Sometimes, you need to assert that Kafka has published a given number of messages. For that, you can use the `AssertPublishedTimes` method:

```go
func TestWithSpecificTopic(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client)

	for range 2 {
		err := kafka.Publish("topic").
			WithHeaders(map[string]string{"key": "value"}).
			WithBody(map[string]any{"key": "value"}).
			Send(client.Context())
		if err != nil {
			t.Fatal(err)
		}
	}

	published.AssertPublishedTimes(2)
}
```

Like `AssertPublished`, it also takes functions matching the messages, such as `kafkatest.Like`, to count only the matching messages.
