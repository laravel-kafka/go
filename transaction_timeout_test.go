package kafka_test

import (
	"context"
	"errors"
	"testing"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"go.laravelkafka.com"
)

// slowTransactionalApp builds an application whose default connection is
// transactional, and waits for Kafka for at most timeout in each transaction
// call.
func slowTransactionalApp(t *testing.T, cluster *cluster, timeout time.Duration) context.Context {
	t.Helper()

	return cluster.app(func(cfg *kafka.Config) {
		conn := cfg.Connections["default"]
		conn.Producer.Options["transactional.id"] = "payments"
		conn.Producer.TransactionTimeout = timeout
		cfg.Connections["default"] = conn
	}).Context()
}

// assertTimedOut asserts that err is a retriable timeout of librdkafka.
func assertTimedOut(t *testing.T, err error) {
	t.Helper()

	var kafkaErr ckafka.Error
	if !errors.As(err, &kafkaErr) || !kafkaErr.IsRetriable() || kafkaErr.Code() != ckafka.ErrTimedOut {
		t.Fatalf("got %v, want a retriable timeout", err)
	}
}

func TestTheTransactionTimeoutBoundsInitializingTransactions(t *testing.T) {
	cluster := newCluster(t, "payments")
	ctx := slowTransactionalApp(t, cluster, 200*time.Millisecond)
	if err := cluster.mock.SetBrokerDown(1); err != nil {
		t.Fatal(err)
	}

	started := time.Now()
	err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error { return nil })

	assertTimedOut(t, err)
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Errorf("initializing the transactions took %s", elapsed)
	}
}

func TestAnEarlierDeadlineOfTheContextBoundsTransactions(t *testing.T) {
	cluster := newCluster(t, "payments")
	ctx := slowTransactionalApp(t, cluster, time.Minute)
	if err := cluster.mock.SetBrokerDown(1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()

	started := time.Now()
	err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error { return nil })

	assertTimedOut(t, err)
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Errorf("initializing the transactions took %s", elapsed)
	}
}

func TestTheProducerIsReplacedWhenTheCommitTimesOutOnEveryAttempt(t *testing.T) {
	cluster := newCluster(t, "payments")
	ctx := slowTransactionalApp(t, cluster, time.Second)
	if err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	stuck, err := kafka.Use("").Producer(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if err := cluster.mock.SetRoundtripDuration(1, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	runs := 0
	err = kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		runs++

		return kafka.Publish("payments").WithBody("unknown").Send(ctx)
	})
	assertTimedOut(t, err)
	if runs != 1 {
		t.Errorf("the function ran %d times, want 1", runs)
	}
	if err := cluster.mock.SetRoundtripDuration(1, 0); err != nil {
		t.Fatal(err)
	}

	err = kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		return kafka.Publish("payments").WithBody("committed").Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
	producer, err := kafka.Use("").Producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if producer == stuck {
		t.Fatal("the connection kept the producer with a commit that timed out")
	}
	waitUntilClosed(t, stuck)

	// The commit that timed out may still have succeeded.
	got := readCommitted(t, cluster, "payments", 1)
	if len(got) == 0 || string(got[len(got)-1].Value) != `"committed"` {
		t.Errorf("read %d committed messages, want the last one committed", len(got))
	}
}

func TestTheProducerIsReplacedWhenTheAbortTimesOutOnEveryAttempt(t *testing.T) {
	cluster := newCluster(t, "payments")
	ctx := slowTransactionalApp(t, cluster, time.Second)
	if err := kafka.Use("").Transaction(ctx, func(ctx context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	stuck, err := kafka.Use("").Producer(ctx)
	if err != nil {
		t.Fatal(err)
	}

	failure := errors.New("the payment was declined")
	err = kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		// librdkafka only asks the coordinator to abort a transaction that
		// registered partitions with it, as delivering a message does.
		if err := kafka.PublishSync("payments").WithBody("aborted").Send(ctx); err != nil {
			return err
		}

		return errors.Join(failure, cluster.mock.SetRoundtripDuration(1, 5*time.Second))
	})
	if !errors.Is(err, failure) {
		t.Fatalf("got %v, want the function's error", err)
	}
	if err := cluster.mock.SetRoundtripDuration(1, 0); err != nil {
		t.Fatal(err)
	}

	err = kafka.Use("").Transaction(ctx, func(ctx context.Context) error {
		return kafka.Publish("payments").WithBody("committed").Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
	producer, err := kafka.Use("").Producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if producer == stuck {
		t.Fatal("the connection kept the producer with an abort that timed out")
	}
	waitUntilClosed(t, stuck)

	// The mock cluster shows the messages of aborted transactions to
	// read_committed consumers too.
	got := readCommitted(t, cluster, "payments", 2)
	if len(got) == 0 || string(got[len(got)-1].Value) != `"committed"` {
		t.Errorf("read %d committed messages, want the last one committed", len(got))
	}
}
