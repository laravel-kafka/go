package kafka_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.laravel.com/eventtest"

	"go.laravelkafka.com"
)

func TestAsyncSendDoesNotPassACanceledSyncSend(t *testing.T) {
	cluster := newCluster(t, "orders")
	reports := make(chan kafka.DeliveryReport, 3)
	client := cluster.app(func(cfg *kafka.Config) {
		conn := cfg.Connections["default"]
		conn.OnDeliveryReport = func(_ context.Context, report kafka.DeliveryReport) {
			reports <- report
		}
		cfg.Connections["default"] = conn
	})
	ctx, stop := context.WithTimeout(client.Context(), 10*time.Second)
	defer stop()
	producer, err := kafka.Use("").Producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { producer.Client().Close() })

	// Warm the main client. The sync client still needs to fetch metadata,
	// so the main client could overtake it if the sends use separate queues.
	if err := kafka.Publish("orders").WithKey("42").WithBody("warmup").Send(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reports:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := cluster.mock.SetRoundtripDuration(1, 40*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	paid := kafka.PublishSync("orders").WithKey("42").WithBody("paid")
	if err := paid.Send(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context cancellation", err)
	}
	shipped := kafka.Publish("orders").WithKey("42").WithBody("shipped")
	if err := shipped.Send(ctx); err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{paid.Message().ID(): 1, shipped.Message().ID(): 2}
	for len(want) > 0 {
		select {
		case report := <-reports:
			if report.Err != nil || report.Offset != want[report.MessageID] {
				t.Fatalf("got %+v, want offsets %v", report, want)
			}
			delete(want, report.MessageID)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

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

func TestSyncSendWaitsForItsReportWhenTheBatchIsSlow(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	if err := cluster.mock.SetRoundtripDuration(1, 30*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	client := cluster.app(nil)
	events := eventtest.New(client, eventtest.Only(kafka.MessageDelivered{}, kafka.PublishingFailed{}))
	ctx, cancel := context.WithTimeout(client.Context(), 5*time.Second)
	defer cancel()
	producer, err := kafka.Use("").Producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { producer.Client().Close() })

	if err := kafka.Publish("orders").WithKey("42").WithBody("paid").Send(ctx); err != nil {
		t.Fatal(err)
	}
	shipped := kafka.PublishSync("orders").WithKey("42").WithBody("shipped")
	if err := shipped.Send(ctx); err != nil {
		t.Fatal(err)
	}
	events.AssertDispatched(func(e kafka.MessageDelivered) bool {
		return e.MessageID == shipped.Message().ID() && e.Offset == 1
	})
	events.AssertDispatchedTimes[kafka.PublishingFailed](0)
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
