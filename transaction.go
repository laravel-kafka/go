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
// The connection's producer options must have a transactional.id, and every
// message published through the connection must then be published inside a
// transaction.
func (c *Connection) Transaction(ctx context.Context, fn func(ctx context.Context) error) error {
	return c.TransactionWithAttempts(ctx, 3, fn)
}

// TransactionWithAttempts runs fn in a Kafka transaction, like
// [Connection.Transaction]. Committing is retried when Kafka says it may
// succeed later, and when Kafka requires the transaction to be aborted, it is
// aborted and fn runs again, up to the given number of attempts. When fn
// returns an error, the transaction is aborted and the error returned.
//
// Some errors are fatal, such as the producer being fenced off by a newer one
// with the same transactional.id. They are returned without aborting the
// transaction, as the producer can't be used anymore, and the connection
// replaces the producer, so the next message or transaction uses a new one.
//
// Initializing transactions, before the first one, and committing or aborting
// each wait for Kafka for up to the connection's
// [ProducerConfig.TransactionTimeout], 30 seconds unless set, or until the
// deadline of ctx when it is earlier. A commit or an abort that times out is
// retried like other retriable errors, so a transaction can block for several
// times that timeout: give ctx a deadline to bound the whole transaction.
// When a commit times out on every attempt, the retriable error is returned,
// but librdkafka keeps the commit running and it may still succeed, so
// running the transaction again could publish its messages twice. The
// connection then replaces the producer, as librdkafka rejects any other
// transaction on it until that commit ends, and Kafka completes or aborts the
// pending transaction once the new producer initializes its transactions. The
// same happens when an abort times out on every attempt.
//
// The connection has a single producer, so transactions on it run one at a
// time, and messages published through it by other goroutines while a
// transaction runs belong to the transaction. Outside of a transaction,
// publishing through the connection returns a [*TransactionRequiredError].
// Transactions can't be nested: starting one with the context fn receives, on
// the same connection, returns [ErrNestedTransaction].
func (c *Connection) TransactionWithAttempts(ctx context.Context, attempts int, fn func(ctx context.Context) error) error {
	k := From(ctx)
	conn, err := k.connection(c.name)
	if err != nil {
		return err
	}
	if ctx.Value(transactionKey{conn}) != nil {
		return fmt.Errorf("kafka: a transaction is already running on the %q connection: %w", conn.name, ErrNestedTransaction)
	}
	ctx = context.WithValue(ctx, transactionKey{conn}, true)

	if k.fake.Load() != nil {
		conn.fakeTransactions.Add(1)
		defer conn.fakeTransactions.Add(-1)

		return fn(ctx)
	}
	if !conn.config.Transactional() {
		return fmt.Errorf("kafka: transactions need a transactional.id in the producer options of the %q connection", conn.name)
	}
	producer, err := conn.producer(ctx)
	if err != nil {
		return err
	}

	return producer.transaction(ctx, max(attempts, 1), fn)
}

// TransactionRequiredError is returned when a message is published through a
// connection whose producer has a transactional.id outside of a transaction,
// before the first one, between two of them, or after the last one. Kafka
// only accepts the messages of such a producer inside a transaction.
type TransactionRequiredError struct {
	Connection string
}

func (e *TransactionRequiredError) Error() string {
	return fmt.Sprintf("kafka: the %q connection has a transactional.id, so its messages can only be published inside a transaction: publish them in the function given to its Transaction method", e.Connection)
}

// ErrNestedTransaction is returned when a transaction starts inside another
// one on the same connection, which would wait for itself forever, as the
// connection runs its transactions one at a time.
var ErrNestedTransaction = errors.New("kafka: transactions can't be nested")

// transactionKey marks the context of a transaction on a connection.
type transactionKey struct {
	conn *connection
}

func (p *Producer) transaction(ctx context.Context, attempts int, fn func(ctx context.Context) error) error {
	p.transactions.Lock()
	defer p.transactions.Unlock()

	if p.closed {
		return p.errClosed()
	}
	if !p.transactionsReady {
		initCtx, cancel := p.transactionContext(ctx)
		err := p.client.InitTransactions(initCtx)
		cancel()
		if err != nil {
			return fmt.Errorf("kafka: initializing the transactions of the %q connection: %w", p.connection, p.observe(err))
		}
		p.transactionsReady = true
	}

	for attempt := 1; ; attempt++ {
		if err := p.client.BeginTransaction(); err != nil {
			return fmt.Errorf("kafka: beginning a transaction on the %q connection: %w", p.connection, p.observe(err))
		}

		p.inTransaction.Store(true)
		err := fn(ctx)
		// librdkafka stops accepting messages once the transaction is being
		// committed or aborted, even when that fails.
		p.inTransaction.Store(false)
		if err == nil {
			err = p.commitTransaction(ctx, attempts)
			if err == nil {
				return nil
			}
			if retriable(err) {
				// The commit timed out on every attempt, so librdkafka keeps
				// it running, rejects anything else until it ends, and it may
				// still succeed. The producer is replaced without aborting it,
				// and Kafka completes or aborts the pending transaction once
				// the new producer initializes its transactions.
				p.stuck.Store(true)

				return err
			}
		}

		if p.HasFatalError() {
			// The producer can't be used anymore, so there is no transaction
			// left to abort.
			return err
		}
		if p.abortTransaction(ctx, attempts) != nil {
			// No other transaction can run on the producer.
			return err
		}
		var kafkaErr ckafka.Error
		if !errors.As(err, &kafkaErr) || !kafkaErr.TxnRequiresAbort() || attempt >= attempts {
			return err
		}
	}
}

// transactionContext bounds a call that initializes, commits or aborts a
// transaction by the connection's transaction timeout, keeping an earlier
// deadline of ctx. librdkafka reads the timeout of these calls from the
// deadline of their context, and waits forever without one.
func (p *Producer) transactionContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, p.config.Producer.transactionTimeout())
}

// commitTransaction commits the current transaction, retrying while Kafka
// says the commit may succeed later.
func (p *Producer) commitTransaction(ctx context.Context, attempts int) error {
	return retryWhen(attempts, retriable, func() error {
		ctx, cancel := p.transactionContext(ctx)
		defer cancel()

		return p.observe(p.client.CommitTransaction(ctx))
	})
}

// abortTransaction aborts the current transaction, retrying while Kafka says
// the abort may succeed later, and logging a failure to do so instead of
// hiding the error that caused it. An abort that timed out on every attempt
// keeps running in librdkafka, which rejects anything else until it ends, so
// the producer is then replaced.
func (p *Producer) abortTransaction(ctx context.Context, attempts int) error {
	err := retryWhen(attempts, retriable, func() error {
		ctx, cancel := p.transactionContext(ctx)
		defer cancel()

		return p.observe(p.client.AbortTransaction(ctx))
	})
	if err != nil {
		if retriable(err) {
			p.stuck.Store(true)
		}
		slog.ErrorContext(ctx, "Kafka could not abort a transaction.", "connection", p.connection, "error", err)
	}

	return err
}

// retryWhen runs op until it succeeds, returns an error retry refuses, or ran
// the given number of attempts, and returns its last error.
func retryWhen(attempts int, retry func(err error) bool, op func() error) error {
	for attempt := 1; ; attempt++ {
		err := op()
		if err == nil || !retry(err) || attempt >= attempts {
			return err
		}
	}
}

// retriable tells whether Kafka says the operation that returned err may
// succeed later.
func retriable(err error) bool {
	var kafkaErr ckafka.Error

	return errors.As(err, &kafkaErr) && kafkaErr.IsRetriable()
}
