package kafka_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/mateusjunges/laravel-kafka-go"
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
