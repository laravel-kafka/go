package kafka_test

import (
	"context"
	"errors"
	"testing"

	"go.laravelkafka.com"
)

func TestTransactionsRunOnTheDefaultConnection(t *testing.T) {
	cluster := newCluster(t, "payments", "ledger")
	ctx := transactionalApp(t, cluster)

	err := kafka.Transaction(ctx, func(ctx context.Context) error {
		return kafka.Publish("payments").WithBody(1).Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}

	runs := 0
	err = kafka.TransactionWithAttempts(ctx, 5, func(ctx context.Context) error {
		runs++
		return kafka.Publish("ledger").WithBody(2).Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
	if runs != 1 {
		t.Errorf("the function ran %d times, want 1", runs)
	}

	if got := readCommitted(t, cluster, "payments", 1); len(got) != 1 {
		t.Errorf("read %d committed payments, want 1", len(got))
	}
	if got := readCommitted(t, cluster, "ledger", 1); len(got) != 1 {
		t.Errorf("read %d committed ledger entries, want 1", len(got))
	}

	if err := kafka.Transaction(ctx, func(ctx context.Context) error {
		return kafka.Transaction(ctx, func(context.Context) error { return nil })
	}); !errors.Is(err, kafka.ErrNestedTransaction) {
		t.Errorf("got %v for a nested transaction, want ErrNestedTransaction", err)
	}
}
