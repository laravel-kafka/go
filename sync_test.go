package kafka_test

import (
	"context"
	"errors"
	"testing"

	"go.laravel.com/eventtest"

	"go.laravelkafka.com"
)

func TestSyncMessagesDoNotOvertakeQueuedMessagesWithTheSameKey(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	client := cluster.app(nil)
	ctx := client.Context()
	events := eventtest.New(client, eventtest.Only(kafka.MessagePublished{}))
	producer, err := kafka.Use("").Producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { producer.Client().Close() })

	// Warm the synchronous client before queuing the message it could pass.
	messages := []*kafka.PendingMessage{
		kafka.PublishSync("orders").WithBody("created"),
		kafka.Publish("orders").WithBody("paid"),
		kafka.PublishSync("orders").WithBody("shipped"),
	}
	for _, message := range messages {
		if err := message.WithKey("42").Send(ctx); err != nil {
			t.Fatal(err)
		}
	}
	events.AssertDispatchedTimes[kafka.MessagePublished](len(messages))

	for i, record := range cluster.read("orders", len(messages)) {
		want := messages[i].Message().ID()
		if got := header(record, "laravel-kafka::message-id"); got != want {
			t.Errorf("message %d has id %q, want %q", i, got, want)
		}
	}
}

func TestTransactionsIncludeSyncMessagesOnAbortAndCommit(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "payments")
	ctx := transactionalApp(t, cluster)
	producer, err := kafka.Use("").Producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Client().Close)

	failure := errors.New("payment declined")
	err = kafka.Transaction(ctx, func(ctx context.Context) error {
		if err := kafka.PublishSync("payments").WithBody("aborted").Send(ctx); err != nil {
			return err
		}

		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("got %v, want %v", err, failure)
	}
	err = kafka.Transaction(ctx, func(ctx context.Context) error {
		if err := kafka.PublishSync("payments").WithBody("sync").Send(ctx); err != nil {
			return err
		}

		return kafka.Publish("payments").WithBody("queued").Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}

	// The mock exposes aborted records even to read_committed consumers.
	// Offset 0 holds the first sync message. Only a transactional send
	// registers the partition and causes the abort marker at offset 1.
	got := readCommitted(t, cluster, "payments", 2)
	if len(got) < 2 {
		t.Fatalf("got %d messages, want at least 2", len(got))
	}
	committed := got[len(got)-2:]
	if offset := committed[0].TopicPartition.Offset; offset != 2 {
		t.Errorf("first committed offset is %d, want 2 after the abort marker", offset)
	}
	if string(committed[0].Value) != `"sync"` || string(committed[1].Value) != `"queued"` {
		t.Errorf("got %s then %s, want sync then queued", committed[0].Value, committed[1].Value)
	}
}
