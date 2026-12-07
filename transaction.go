package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// Transaction runs fn in a Kafka transaction, so the messages it publishes
// through this connection are delivered all together, or not at all. It is
// [Connection.TransactionWithAttempts] with three attempts:
//
//	err := kafka.Use("payments").Transaction(ctx, func(ctx context.Context) error {
//		if err := kafka.Use("payments").Publish("payments").WithBody(payment).Send(ctx); err != nil {
//			return err
//		}
//
//		return kafka.Use("payments").Publish("ledger").WithBody(entry).Send(ctx)
//	})
//
// The connection's producer options must have a transactional.id.
func (c *Connection) Transaction(ctx context.Context, fn func(ctx context.Context) error) error {
	return c.TransactionWithAttempts(ctx, 3, fn)
}

// TransactionWithAttempts runs fn in a Kafka transaction, like
// [Connection.Transaction]. Committing is retried when Kafka says it may
// succeed later, and when Kafka requires the transaction to be aborted, it is
// aborted and fn runs again, up to the given number of attempts. When fn
// returns an error, the transaction is aborted and the error returned.
//
// The connection has a single producer, so transactions on it run one at a
// time, and messages published through it by other goroutines while a
// transaction runs belong to the transaction.
func (c *Connection) TransactionWithAttempts(ctx context.Context, attempts int, fn func(ctx context.Context) error) error {
	m := from(ctx)
	if m.fake.Load() != nil {
		return fn(ctx)
	}
	conn, err := m.connection(c.name)
	if err != nil {
		return err
	}
	if _, ok := mergeOptions(conn.config.Options, conn.config.Producer.Options)["transactional.id"]; !ok {
		return fmt.Errorf("kafka: transactions need a transactional.id in the producer options of the %q connection", conn.name)
	}
	producer, err := conn.producer(ctx)
	if err != nil {
		return err
	}

	return producer.transaction(ctx, max(attempts, 1), fn)
}

func (p *Producer) transaction(ctx context.Context, attempts int, fn func(ctx context.Context) error) error {
	p.transactions.Lock()
	defer p.transactions.Unlock()

	if !p.transactionsReady {
		if err := p.client.InitTransactions(ctx); err != nil {
			return fmt.Errorf("kafka: initializing the transactions of the %q connection: %w", p.connection, err)
		}
		p.transactionsReady = true
	}

	for attempt := 1; ; attempt++ {
		if err := p.client.BeginTransaction(); err != nil {
			return fmt.Errorf("kafka: beginning a transaction on the %q connection: %w", p.connection, err)
		}

		err := fn(ctx)
		if err == nil {
			err = p.commitTransaction(ctx, attempts)
			if err == nil {
				return nil
			}
		}

		var kafkaErr ckafka.Error
		if errors.As(err, &kafkaErr) && kafkaErr.IsFatal() {
			// The producer can't be used anymore, so there is no transaction
			// left to abort.
			return err
		}
		p.abortTransaction(ctx)
		if !errors.As(err, &kafkaErr) || !kafkaErr.TxnRequiresAbort() || attempt >= attempts {
			return err
		}
	}
}

// commitTransaction commits the current transaction, retrying while Kafka
// says the commit may succeed later.
func (p *Producer) commitTransaction(ctx context.Context, attempts int) error {
	for attempt := 1; ; attempt++ {
		err := p.client.CommitTransaction(ctx)
		var kafkaErr ckafka.Error
		if err == nil || !errors.As(err, &kafkaErr) || !kafkaErr.IsRetriable() || attempt >= attempts {
			return err
		}
	}
}

// abortTransaction aborts the current transaction, logging a failure to do so
// instead of hiding the error that caused it.
func (p *Producer) abortTransaction(ctx context.Context) {
	if err := p.client.AbortTransaction(ctx); err != nil {
		slog.ErrorContext(ctx, "Kafka could not abort a transaction.", "connection", p.connection, "error", err)
	}
}
