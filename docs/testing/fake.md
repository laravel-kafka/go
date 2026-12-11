---
title: Kafka fake
weight: 1
---

When testing your application, you usually don't want to publish or consume real Kafka messages. Calling `kafkatest.New` installs a fake in the application your test client tests, so no message leaves your application, and you can make assertions about the messages it published:

```go
package feature_test

import (
	"net/url"
	"testing"

	"go.laravelkafka.com"
	"go.laravelkafka.com/kafkatest"

	"app/tests"
)

func TestOrdersArePublished(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client)

	client.Post("/orders", url.Values{"product": {"book"}}).AssertRedirect("/orders")

	published.AssertPublishedOn("orders", func(m *kafka.Message) bool {
		return m.Body().(map[string]any)["product"] == "book"
	})
}
```

The fake belongs to the application of the client, so tests running in parallel never see each other's messages, and there is nothing to restore when the test ends. Unlike Laravel's own fakes, `kafkatest.New` takes the test as its first argument, which its assertions report failures to.

The fake replaces every [connection](/advanced-usage/connections), so messages published with `kafka.Publish`, `kafka.PublishSync` or through `kafka.Use("name")` are all recorded, and connections that are not configured can be used without a configuration. Transactions, started with `kafka.Transaction` or through a connection, run their function, recording the messages it publishes. Like a real producer, a connection configured with a `transactional.id` only publishes inside a transaction, and returns a `*kafka.TransactionRequiredError` otherwise, so tests catch a message published outside of one. Messages faked consumers send to their [dead letter queue](/testing/mocking-your-kafka-consumer#failed-messages) are recorded as published too, without a transaction, as a real consumer publishes them. `kafka.Lag` and the `Lag` method of a connection return no partitions, without connecting to Kafka. Shared [middleware](/advanced-usage/middlewares) are kept, so faked consumers go through them like real ones.

The following assertions are available:

- [`AssertPublished`](/testing/assert-published): a message was published.
- [`AssertPublishedOn`](/testing/assert-published-on): a message was published on a topic.
- [`AssertPublishedTimes`](/testing/assert-published-times): a number of messages were published.
- [`AssertPublishedOnTimes`](/testing/assert-published-on-times): a number of messages were published on a topic.
- [`AssertNotPublished`](/testing/assert-not-published): a message was not published.
- [`AssertNothingPublishedOn`](/testing/assert-not-published): no message was published on a topic.
- [`AssertNothingPublished`](/testing/assert-nothing-published): no message was published.

They take functions receiving each published message and returning whether it matches, and a published message must match every one of them. To compare a published message with an expected one, use `kafkatest.Like`, which matches the messages with the same key, headers and body. Message [ids](/producing-messages/configuring-message-payload#message-ids) are ignored, since every message gets its own. Each assertion returns the fake, so they chain, and `Published` returns the published messages to check them yourself.

To test consumers, including [consumer definitions](/consuming-messages/class-structure), see [mocking your kafka consumer](/testing/mocking-your-kafka-consumer).
