package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
)

// Connection is a connection to one of the Kafka clusters of
// [Config.Connections]. Get one with [Use]. It is only a name until a method
// receives the application's context, so you may keep it in a variable.
type Connection struct {
	name string
}

// Use returns the connection with the given name, or the default connection
// for an empty name:
//
//	err := kafka.Use("analytics").Publish("page-views").WithBody(view).Send(ctx)
func Use(name string) *Connection {
	return &Connection{name: name}
}

// Publish starts a message to the given topic, queued on the connection's
// producer when sent, and delivered in the background.
func (c *Connection) Publish(topic string) *PendingMessage {
	return newPendingMessage(c, topic, false)
}

// PublishSync starts a message to the given topic, which Send waits for Kafka
// to acknowledge.
func (c *Connection) PublishSync(topic string) *PendingMessage {
	return newPendingMessage(c, topic, true)
}

// Flush waits until every message queued on the connection's producer is
// delivered.
func (c *Connection) Flush(ctx context.Context) error {
	conn, err := From(ctx).connection(c.name)
	if err != nil {
		return err
	}

	return conn.flush(ctx)
}

// Producer returns the connection's shared producer, creating it on first use.
// Synchronous sends can use a separate client inside it. After a fatal error,
// or a transaction commit or abort that timed out on every attempt, the
// connection closes its producer and creates a new one, so get the producer
// again instead of keeping it.
func (c *Connection) Producer(ctx context.Context) (*Producer, error) {
	conn, err := From(ctx).connection(c.name)
	if err != nil {
		return nil, err
	}

	return conn.producer(ctx)
}

// Publish starts a message to the given topic on the default connection. The
// message is queued on the connection's producer when sent, and delivered in
// the background:
//
//	err := kafka.Publish("orders").WithKey("42").WithBody(order).Send(ctx)
//
// Queued messages are flushed every second while the server, queue workers
// and consumers run, when they shut down, before a consumer stores the offset
// of a message, and when you call [Flush]. In a one-off command, call [Flush]
// before returning, or use [PublishSync].
func Publish(topic string) *PendingMessage {
	return Use("").Publish(topic)
}

// PublishSync starts a message to the given topic on the default connection,
// which Send waits for Kafka to acknowledge.
func PublishSync(topic string) *PendingMessage {
	return Use("").PublishSync(topic)
}

// Flush waits until the messages queued on every connection's producer are
// delivered.
func Flush(ctx context.Context) error {
	return From(ctx).flush(ctx)
}

// Transaction runs fn in a Kafka transaction on the default connection, like
// [Connection.Transaction], so the messages fn publishes through the default
// connection are delivered all together, or not at all:
//
//	err := kafka.Transaction(ctx, func(ctx context.Context) error {
//		if err := kafka.Publish("payments").WithBody(payment).Send(ctx); err != nil {
//			return err
//		}
//
//		return kafka.Publish("ledger").WithBody(entry).Send(ctx)
//	})
//
// The default connection's producer options must have a transactional.id.
func Transaction(ctx context.Context, fn func(ctx context.Context) error) error {
	return Use("").Transaction(ctx, fn)
}

// TransactionWithAttempts runs fn in a Kafka transaction on the default
// connection, retrying it up to the given number of attempts, like
// [Connection.TransactionWithAttempts].
func TransactionWithAttempts(ctx context.Context, attempts int, fn func(ctx context.Context) error) error {
	return Use("").TransactionWithAttempts(ctx, attempts, fn)
}

// connection is the state of a connection in one application.
type connection struct {
	name   string
	config *ConnectionConfig
	idKey  string
	// queues is set on the internal sync client so deliveries on either
	// client release the same topic reservation.
	queues *topicQueues

	mu     sync.Mutex
	client *Producer

	// fakeTransactions counts the transactions running on the connection
	// while it is faked.
	fakeTransactions atomic.Int32
}

// connection returns the named connection, or the default one for an empty
// name.
func (k *Kafka) connection(name string) (*connection, error) {
	if name == "" {
		name = k.config.Default
	}

	k.mu.Lock()
	defer k.mu.Unlock()

	if conn, ok := k.connections[name]; ok {
		return conn, nil
	}
	cfg, ok := k.config.Connections[name]
	if !ok && k.fake.Load() != nil {
		// The fake never talks to Kafka, so tests don't need to configure
		// every connection the application uses.
		cfg, ok = NewConnectionConfig("localhost:9092"), true
	}
	if !ok {
		return nil, fmt.Errorf("kafka: the connection %q is not configured: add it to Config.Connections, which has %s", name, joinNames(slices.Sorted(maps.Keys(k.config.Connections))))
	}
	conn := &connection{name: name, config: &cfg, idKey: k.config.MessageIDKey}
	k.connections[name] = conn

	return conn, nil
}

// flush flushes the producers of every connection that has one.
func (k *Kafka) flush(ctx context.Context) error {
	k.mu.Lock()
	connections := slices.Collect(maps.Values(k.connections))
	k.mu.Unlock()

	var errs []error
	for _, conn := range connections {
		errs = append(errs, conn.flush(ctx))
	}

	return errors.Join(errs...)
}

// producer returns the connection's producer, creating it on first use, and
// again after a fatal error or a transaction that timed out.
func (c *connection) producer(ctx context.Context) (*Producer, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if producer := c.current(); producer != nil {
		return producer, nil
	}
	producer, err := newProducer(ctx, c)
	if err != nil {
		return nil, err
	}
	c.client = producer

	return producer, nil
}

// current returns the connection's producer, if it has one. librdkafka can't
// use a producer after a fatal error, like being fenced off by a newer
// transactional producer, nor run another transaction on it after a commit or
// an abort timed out on every attempt, so such a producer is closed in the
// background and forgotten. Its caller must hold c.mu.
func (c *connection) current() *Producer {
	if c.client != nil && c.client.replaceable() {
		go c.client.close()
		c.client = nil
	}

	return c.client
}

// activeProducer returns the current producer without creating one.
func (c *connection) activeProducer() *Producer {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.current()
}

// flush flushes the connection's producer, if it has one.
func (c *connection) flush(ctx context.Context) error {
	producer := c.activeProducer()
	if producer == nil {
		return nil
	}

	return producer.Flush(ctx)
}

// close retires a synchronous client with its owning producer.
func (c *connection) close() {
	c.mu.Lock()
	producer := c.client
	c.client = nil
	c.mu.Unlock()

	if producer != nil {
		producer.close()
	}
}

func joinNames(names []string) string {
	if len(names) == 0 {
		return "none"
	}
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = fmt.Sprintf("%q", name)
	}

	return fmt.Sprint(quoted)
}
