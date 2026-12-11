package kafka_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.laravel.com/eventtest"

	"go.laravelkafka.com"
	"go.laravelkafka.com/kafkatest"
)

func transactionalApp(t *testing.T, cluster *cluster) context.Context {
	t.Helper()

	return cluster.app(func(cfg *kafka.Config) {
		cfg.Connections["default"].Producer.Options["transactional.id"] = "payments"
	}).Context()
}

func TestTransactionsDeliverTheirMessagesOnCommit(t *testing.T) {
	cluster := newCluster(t, "payments", "ledger")
	ctx := transactionalApp(t, cluster)

	err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		if err := kafka.Publish("payments").WithBody(1).Send(ctx); err != nil {
			return err
		}

		return kafka.Publish("ledger").WithBody(2).Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}

	if got := readCommitted(t, cluster, "payments", 1); len(got) != 1 {
		t.Errorf("read %d committed payments, want 1", len(got))
	}
	if got := readCommitted(t, cluster, "ledger", 1); len(got) != 1 {
		t.Errorf("read %d committed ledger entries, want 1", len(got))
	}
}

func TestTransactionsAreAbortedWhenTheCallbackFails(t *testing.T) {
	cluster := newCluster(t, "payments")
	ctx := transactionalApp(t, cluster)
	failure := errors.New("the payment was declined")

	err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		if err := kafka.Publish("payments").WithBody("aborted").Send(ctx); err != nil {
			return err
		}

		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("got %v, want the callback's error", err)
	}

	err = kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		return kafka.Publish("payments").WithBody("committed").Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}

	got := readCommitted(t, cluster, "payments", 1)
	if len(got) != 1 || string(got[0].Value) != `"committed"` {
		t.Errorf("read %d committed messages, want only the committed one", len(got))
	}
}

func TestTransactionsNeedATransactionalID(t *testing.T) {
	cluster := newCluster(t)
	ctx := cluster.app(nil).Context()

	err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error { return nil })

	if err == nil || !strings.Contains(err.Error(), "transactional.id") {
		t.Errorf("got %v", err)
	}
}

// assertRequiresTransaction asserts that err tells a message was published
// outside a transaction on the default connection.
func assertRequiresTransaction(t *testing.T, err error, when string) {
	t.Helper()

	var required *kafka.TransactionRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("%s: got %v, want a TransactionRequiredError", when, err)
	}
	if required.Connection != "default" || !strings.Contains(err.Error(), `the "default" connection has a transactional.id`) {
		t.Errorf("%s: got %q", when, err)
	}
}

func TestMessagesOfATransactionalConnectionAreOnlyPublishedInsideATransaction(t *testing.T) {
	cluster := newCluster(t, "ledger")
	client := cluster.app(func(cfg *kafka.Config) {
		cfg.Connections["default"].Producer.Options["transactional.id"] = "payments"
	})
	events := eventtest.New(client, eventtest.Only(kafka.PublishingMessage{}))
	ctx := client.Context()
	publish := func(ctx context.Context) error { return kafka.Publish("ledger").WithBody(10).Send(ctx) }

	assertRequiresTransaction(t, publish(ctx), "before the first transaction")
	assertRequiresTransaction(t, kafka.PublishSync("ledger").WithBody(10).Send(ctx), "synchronously")
	events.AssertNotDispatched[kafka.PublishingMessage]()

	if err := kafka.Use("").Transaction(ctx, publish); err != nil {
		t.Fatal(err)
	}
	assertRequiresTransaction(t, publish(ctx), "after a committed transaction")

	failure := errors.New("the payment was declined")
	err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		if err := publish(ctx); err != nil {
			return err
		}

		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("got %v, want the callback's error", err)
	}
	assertRequiresTransaction(t, publish(ctx), "after an aborted transaction")

	events.AssertDispatchedTimes[kafka.PublishingMessage](2)
}

func TestATransactionalIDInTheConnectionOptionsRequiresATransaction(t *testing.T) {
	cluster := newCluster(t, "ledger")
	ctx := cluster.app(func(cfg *kafka.Config) {
		conn := cfg.Connections["default"]
		conn.Options = map[string]any{"transactional.id": "payments"}
		cfg.Connections["default"] = conn
	}).Context()

	assertRequiresTransaction(t, kafka.Publish("ledger").WithBody(10).Send(ctx), "with the id in the connection options")

	err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		return kafka.Publish("ledger").WithBody(10).Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestAnEmptyTransactionalIDLeavesTheConnectionWithoutTransactions(t *testing.T) {
	for name, id := range map[string]any{"nil": nil, "empty": ""} {
		t.Run(name, func(t *testing.T) {
			cluster := newCluster(t, "ledger")
			ctx := cluster.app(func(cfg *kafka.Config) {
				cfg.Connections["default"].Producer.Options["transactional.id"] = id
			}).Context()

			if err := kafka.PublishSync("ledger").WithBody(10).Send(ctx); err != nil {
				t.Fatal(err)
			}

			err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error { return nil })
			if err == nil || !strings.Contains(err.Error(), "transactions need a transactional.id") {
				t.Errorf("got %v", err)
			}
		})
	}
}

func TestMessagesPublishedByOtherGoroutinesDuringATransactionBelongToIt(t *testing.T) {
	cluster := newCluster(t, "ledger")
	ctx := transactionalApp(t, cluster)

	err := kafka.Use("").Transaction(ctx, func(context.Context) error {
		published := make(chan error)
		go func() { published <- kafka.Publish("ledger").WithBody("joined").Send(ctx) }()

		return <-published
	})
	if err != nil {
		t.Fatal(err)
	}

	if got := readCommitted(t, cluster, "ledger", 1); len(got) != 1 {
		t.Errorf("read %d committed messages, want 1", len(got))
	}
}

func TestFakedTransactionalConnectionsOnlyPublishInsideATransaction(t *testing.T) {
	client := newApp(t, func(cfg *kafka.Config) {
		cfg.Connections["default"].Producer.Options["transactional.id"] = "payments"
	})
	fake := kafkatest.New(t, client)
	ctx := client.Context()

	assertRequiresTransaction(t, kafka.Publish("ledger").WithBody(10).Send(ctx), "with the fake")
	fake.AssertNothingPublished()

	err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		return kafka.Publish("ledger").WithBody(10).Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
	assertRequiresTransaction(t, kafka.Publish("ledger").WithBody(10).Send(ctx), "after a faked transaction")
	if err := kafka.Use("analytics").Publish("page-views").Send(ctx); err != nil {
		t.Errorf("an unconfigured connection without a transactional.id: %v", err)
	}

	fake.AssertPublishedOnTimes("ledger", 1)
}

// readCommitted reads the committed messages of topic, until it has want of
// them, and for a little longer to catch any extra one.
func readCommitted(t *testing.T, cluster *cluster, topic string, want int) []*ckafka.Message {
	t.Helper()

	consumer, err := ckafka.NewConsumer(&ckafka.ConfigMap{
		"bootstrap.servers": cluster.brokers(),
		"group.id":          "committed-" + topic,
		"auto.offset.reset": "earliest",
		"isolation.level":   "read_committed",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	if err := consumer.Subscribe(topic, nil); err != nil {
		t.Fatal(err)
	}

	var messages []*ckafka.Message
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if message, err := consumer.ReadMessage(100 * time.Millisecond); err == nil {
			messages = append(messages, message)
		}
		if extra := time.Now().Add(500 * time.Millisecond); len(messages) == want && extra.Before(deadline) {
			deadline = extra
		}
	}

	return messages
}
