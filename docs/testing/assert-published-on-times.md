---
title: Assert published on times
weight: 6
---

To assert that messages were published on a given topic a given number of times, you can use the `AssertPublishedOnTimes` method:

```go
func TestWithSpecificTopic(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client)

	for range 2 {
		err := kafka.Publish("some-kafka-topic").
			WithHeaders(map[string]string{"key": "value"}).
			WithBody(map[string]any{"key": "value"}).
			Send(client.Context())
		if err != nil {
			t.Fatal(err)
		}
	}

	published.AssertPublishedOnTimes("some-kafka-topic", 2)
}
```

Like `AssertPublishedOn`, it also takes functions matching the messages, to count only the matching ones.
