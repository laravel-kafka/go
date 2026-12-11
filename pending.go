package kafka

import (
	"context"
	"errors"
)

// PendingMessage builds a message to publish. Start one with [Publish] or
// [PublishSync], and send it with Send. Its changes apply, in order, to a
// copy of the message when it is sent, so they are kept when the message is
// replaced with WithMessage, whether they were made before or after.
type PendingMessage struct {
	connection *Connection
	topic      string
	sync       bool
	message    *Message
	changes    []func(message *Message)
	serializer Serializer
}

func newPendingMessage(connection *Connection, topic string, sync bool) *PendingMessage {
	return &PendingMessage{connection: connection, topic: topic, sync: sync, message: NewMessage()}
}

// OnTopic sets the topic the message is published to.
func (p *PendingMessage) OnTopic(topic string) *PendingMessage {
	return p.change(func(m *Message) { m.OnTopic(topic) })
}

// OnPartition sets the partition the message is published to, instead of the
// one the partitioner chooses.
func (p *PendingMessage) OnPartition(partition int32) *PendingMessage {
	return p.change(func(m *Message) { m.OnPartition(partition) })
}

// WithKey sets the key of the message.
func (p *PendingMessage) WithKey(key string) *PendingMessage {
	return p.change(func(m *Message) { m.WithKey(key) })
}

// WithBody sets the body of the message, which the connection's serializer
// turns into bytes, as JSON by default.
func (p *PendingMessage) WithBody(body any) *PendingMessage {
	return p.change(func(m *Message) { m.WithBody(body) })
}

// WithHeaders replaces the headers of the message.
func (p *PendingMessage) WithHeaders(headers map[string]string) *PendingMessage {
	return p.change(func(m *Message) { m.WithHeaders(headers) })
}

// WithHeader sets a single header of the message.
func (p *PendingMessage) WithHeader(name, value string) *PendingMessage {
	return p.change(func(m *Message) { m.WithHeader(name, value) })
}

// WithMessage publishes the given message, with the changes made through this
// pending message applied to a copy of it. The given message isn't modified.
func (p *PendingMessage) WithMessage(message *Message) *PendingMessage {
	p.message = message

	return p
}

// WithSerializer serializes this message with the given serializer instead
// of the connection's.
func (p *PendingMessage) WithSerializer(serializer Serializer) *PendingMessage {
	p.serializer = serializer

	return p
}

// When applies fn to the message only when condition is true, keeping
// conditional changes inline:
//
//	kafka.Publish("orders").When(order.Priority, func(p *kafka.PendingMessage) *kafka.PendingMessage {
//		return p.WithHeader("priority", "high")
//	})
func (p *PendingMessage) When(condition bool, fn func(p *PendingMessage) *PendingMessage) *PendingMessage {
	if !condition {
		return p
	}

	return fn(p)
}

// Message returns the message that is published, with every change applied.
// The topic given to Publish is used when the message has no topic of its own.
func (p *PendingMessage) Message() *Message {
	message := p.message.clone()
	for _, change := range p.changes {
		change(message)
	}
	if message.Topic() == "" {
		message.OnTopic(p.topic)
	}

	return message
}

// Send publishes the message. A message started with Publish is queued on the
// connection's producer and delivered in the background, while one started
// with PublishSync returns once Kafka acknowledged it.
func (p *PendingMessage) Send(ctx context.Context) error {
	message := p.Message()
	if message.Topic() == "" {
		return errors.New("kafka: the message can't be published without a topic: pass one to Publish, or call OnTopic")
	}

	k := From(ctx)
	if state := k.fake.Load(); state != nil {
		conn, err := k.connection(p.connection.name)
		if err != nil {
			return err
		}
		// Like a real producer, a producer with a transactional.id only
		// publishes messages inside a transaction.
		if conn.config.Transactional() && conn.fakeTransactions.Load() == 0 {
			return &TransactionRequiredError{Connection: conn.name}
		}
		state.Record(message)

		return nil
	}

	producer, err := p.connection.Producer(ctx)
	if err != nil {
		return err
	}
	if p.sync {
		return producer.ProduceSync(ctx, message, p.serializer)
	}

	return producer.Produce(ctx, message, p.serializer)
}

func (p *PendingMessage) change(change func(message *Message)) *PendingMessage {
	p.changes = append(p.changes, change)

	return p
}
