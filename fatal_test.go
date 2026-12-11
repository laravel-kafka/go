package kafka_test

import (
	"context"
	"errors"
	"testing"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.laravel.com/eventtest"

	"go.laravelkafka.com"
	"go.laravelkafka.com/kafkatest"
)

// failFatally raises a fatal error in the connection's producer, as when a
// newer producer with the same transactional.id fences it off.
func failFatally(t *testing.T, ctx context.Context) *kafka.Producer {
	t.Helper()

	producer, err := kafka.Use("").Producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if code := producer.Client().TestFatalError(ckafka.ErrFenced, "fenced by a newer producer"); code != ckafka.ErrNoError {
		t.Fatalf("raising a fatal error: %v", code)
	}
	if !producer.HasFatalError() {
		t.Fatal("the producer has no fatal error")
	}

	return producer
}

// waitUntilClosed waits for the connection to close a replaced producer.
func waitUntilClosed(t *testing.T, producer *kafka.Producer) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for !producer.Client().IsClosed() {
		if time.Now().After(deadline) {
			t.Fatal("the replaced producer was not closed")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestTheConnectionReplacesAProducerAfterAFatalError(t *testing.T) {
	cluster := newCluster(t, "orders")
	ctx := cluster.app(nil).Context()

	if err := kafka.PublishSync("orders").WithBody(1).Send(ctx); err != nil {
		t.Fatal(err)
	}
	fatal := failFatally(t, ctx)

	producer, err := kafka.Use("").Producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if producer == fatal {
		t.Fatal("the connection kept the producer with a fatal error")
	}
	if err := kafka.PublishSync("orders").WithBody(2).Send(ctx); err != nil {
		t.Fatal(err)
	}
	waitUntilClosed(t, fatal)

	if err := fatal.Produce(ctx, kafka.NewMessage().OnTopic("orders"), nil); err == nil {
		t.Error("the closed producer queued a message")
	}
	if err := fatal.Flush(ctx); err != nil {
		t.Errorf("flushing the closed producer: %v", err)
	}
	if got := cluster.read("orders", 2); len(got) != 2 {
		t.Errorf("read %d messages, want 2", len(got))
	}
}

func TestFlushingReplacesAProducerAfterAFatalError(t *testing.T) {
	cluster := newCluster(t, "orders")
	ctx := cluster.app(nil).Context()
	fatal := failFatally(t, ctx)

	if err := kafka.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	waitUntilClosed(t, fatal)
}

func TestTheMessagesOfAReplacedProducerAreReportedAsFailed(t *testing.T) {
	cluster := newCluster(t, "orders")
	reports := make(chan kafka.DeliveryReport, 10)
	client := cluster.app(func(cfg *kafka.Config) {
		conn := cfg.Connections["default"]
		conn.OnDeliveryReport = func(_ context.Context, report kafka.DeliveryReport) {
			reports <- report
		}
		cfg.Connections["default"] = conn
	})
	events := eventtest.New(client, eventtest.Only(kafka.MessageDeliveryFailed{}))
	ctx := client.Context()
	if err := cluster.mock.SetBrokerDown(1); err != nil {
		t.Fatal(err)
	}
	if err := kafka.Publish("orders").WithBody("paid").Send(ctx); err != nil {
		t.Fatal(err)
	}
	fatal := failFatally(t, ctx)

	if _, err := kafka.Use("").Producer(ctx); err != nil {
		t.Fatal(err)
	}
	waitUntilClosed(t, fatal)

	select {
	case report := <-reports:
		if report.Err == nil || report.Topic != "orders" {
			t.Errorf("got the report %+v, want a failure", report)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the message of the replaced producer was not reported")
	}
	events.AssertDispatched(func(e kafka.MessageDeliveryFailed) bool {
		return e.Topic == "orders" && string(e.Payload) == `"paid"`
	})
}

func TestTransactionsReturnFatalErrorsAndTheNextOneUsesANewProducer(t *testing.T) {
	cluster := newCluster(t, "payments")
	ctx := transactionalApp(t, cluster)

	var fatal *kafka.Producer
	err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		if err := kafka.Publish("payments").WithBody("lost").Send(ctx); err != nil {
			return err
		}
		fatal = failFatally(t, ctx)

		return nil
	})
	if err == nil {
		t.Fatal("the transaction of a producer with a fatal error was committed")
	}

	err = kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		return kafka.Publish("payments").WithBody("committed").Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
	waitUntilClosed(t, fatal)

	got := readCommitted(t, cluster, "payments", 1)
	if len(got) != 1 || string(got[0].Value) != `"committed"` {
		t.Errorf("read %d committed messages, want only the committed one", len(got))
	}
}

func TestTransactionsCantBeNested(t *testing.T) {
	cluster := newCluster(t, "payments")
	ctx := transactionalApp(t, cluster)

	var nested error
	err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		nested = kafka.Use("").Transaction(ctx, func(ctx context.Context) error { return nil })

		return kafka.Publish("payments").WithBody(1).Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}

	if !errors.Is(nested, kafka.ErrNestedTransaction) {
		t.Errorf("got %v, want ErrNestedTransaction", nested)
	}
}

func TestFakedTransactionsCantBeNested(t *testing.T) {
	client := newApp(t, nil)
	kafkatest.New(t, client)
	ctx := client.Context()

	err := kafka.Use("payments").Transaction(ctx, func(ctx context.Context) error {
		if err := kafka.Use("analytics").Transaction(ctx, func(ctx context.Context) error { return nil }); err != nil {
			return err
		}

		return kafka.Use("payments").Transaction(ctx, func(ctx context.Context) error { return nil })
	})

	if !errors.Is(err, kafka.ErrNestedTransaction) {
		t.Errorf("got %v, want ErrNestedTransaction", err)
	}
}
