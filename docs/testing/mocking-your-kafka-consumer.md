---
title: Mocking your kafka consumer
weight: 7
---

If you want to test that your consumers are working correctly, you can mock and execute the consumer to ensure that everything works as expected.

You just need to tell the fake which messages the consumer should receive, with the `ShouldReceiveMessages` method, and then start your consumer. The fake runs every given message through the consumer and stops after the last one, so you can perform whatever assertions you want to.

For example, let's say you want to test that a blog post is published after consuming a `post-published` message:

```go
func TestPostIsMarkedAsPublished(t *testing.T) {
	client := tests.New(t)
	post := client.Create(factories.Post)

	// First, install the fake, and tell it which messages the consumer should receive:
	kafkatest.New(t, client).ShouldReceiveMessages(
		&kafka.ConsumerMessage{
			Topic: "mark-post-as-published-topic",
			Body:  map[string]any{"post_id": post.ID},
		},
	)

	// Now, build your consumer and start consuming messages. It consumes only the
	// messages given to ShouldReceiveMessages:
	consumer, err := kafka.NewConsumer("mark-post-as-published-topic").
		WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, _ *kafka.Consumer) error {
			_, err := db.Table("posts").
				WhereEq("id", message.Body.(map[string]any)["post_id"]).
				Update(ctx, db.Values{"status": "published"})

			return err
		}).
		Build(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := consumer.Consume(client.Context()); err != nil {
		t.Fatal(err)
	}

	// Then, assert on what the consumer did:
	client.AssertDatabaseHas("posts", db.Values{"id": post.ID, "status": "published"})
}
```

Only the topic and the body of the messages are usually relevant. The partition and the offset default to `0`, the headers to none, the key to an empty string, and the timestamp to the zero time. A message given with a `Payload` and no `Body` goes through the consumer's deserializer, as a real one would.

### Failed messages

Faked consumers handle failed messages like real ones: they are [retried](/consuming-messages/handling-failed-messages), with the attempt number in the `Attempts` field of the message, the failure callback is called, and the message is then sent to the dead letter queue, skipped, or stops the consumer with a `*kafka.StoppedOnFailureError`. Messages sent to the dead letter queue are recorded like any published message, with the `Body` of the consumed message (not serialized), its key and headers, and the [headers describing the failure](/consuming-messages/configuring-consumer-options#configuring-a-dead-letter-queue). You can assert them like the messages your code publishes:

```go
func TestInvalidOrdersGoToTheDeadLetterQueue(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client).ShouldReceiveMessages(
		&kafka.ConsumerMessage{Topic: "orders", Body: map[string]any{"id": "not a number"}},
	)

	consumer, err := kafka.ConsumerFor(consumers.StoreOrder{}).Build(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := consumer.Consume(client.Context()); err != nil {
		t.Fatal(err)
	}

	published.AssertPublishedOn("orders-dlq", func(message *kafka.Message) bool {
		header, _ := message.Header(kafka.DLQHeaderOriginalTopic)

		return header == "orders"
	})
}
```

Like the dead letter queue producer of a real consumer, recording a dead letter never requires a transaction, so faked consumers on a connection with a `transactional.id` record their dead letters too. The `kafka.MessageSentToDLQ` event is dispatched as well, so tests asserting it with the event fake keep working. Since dead letters count as published messages, `AssertNothingPublished` and `AssertPublishedTimes` see them: a test of a consumer with a dead letter queue that only cares about another topic should use `AssertNothingPublishedOn` or `AssertPublishedOnTimes` with that topic.

### Testing consumer definitions

[Consumer definitions](/consuming-messages/class-structure) can be tested the same way, building them with the `kafka.ConsumerFor` function, or by running the `kafka:consume` command:

```go
func TestOrdersAreCreated(t *testing.T) {
	client := tests.New(t)
	kafkatest.New(t, client).ShouldReceiveMessages(
		&kafka.ConsumerMessage{Topic: "orders", Body: map[string]any{"id": 1}},
	)

	client.Command("kafka:consume store-order").AssertSuccessful()

	client.AssertDatabaseHas("orders", db.Values{"id": 1})
}
```

Every consumer receives every message given to the fake, whatever its topics, and stops as if its partitions were empty once it handled them all.
