package kafka

import (
	"encoding/json"
	"maps"
	"time"

	"github.com/google/uuid"
)

// PartitionAny lets the producer's partitioner choose the partition of a
// message, from its key.
const PartitionAny int32 = -1

// defaultMessageIDKey is the header holding the id of a message when the
// application's configuration isn't at hand, as for a consumed message built
// by a test.
const defaultMessageIDKey = "laravel-kafka::message-id"

// Message is a message to publish. Build one with [NewMessage], or let
// [Publish] build it. Each message gets an id when it is created, which it
// keeps for its whole life and is sent in the header named by
// [Config.MessageIDKey].
type Message struct {
	id        string
	topic     string
	partition int32
	key       string
	headers   map[string]string
	body      any
}

// NewMessage returns an empty message with a new id, published to the
// partition the partitioner chooses.
func NewMessage() *Message {
	return &Message{
		id:        uuid.NewString(),
		partition: PartitionAny,
		headers:   map[string]string{},
	}
}

// ID returns the id of the message.
func (m *Message) ID() string { return m.id }

// Topic returns the topic the message is published to.
func (m *Message) Topic() string { return m.topic }

// Partition returns the partition the message is published to, or
// [PartitionAny].
func (m *Message) Partition() int32 { return m.partition }

// Key returns the key of the message.
func (m *Message) Key() string { return m.key }

// Body returns the body of the message, before it is serialized.
func (m *Message) Body() any { return m.body }

// Headers returns a copy of the headers of the message, without its id.
func (m *Message) Headers() map[string]string { return maps.Clone(m.headers) }

// Header returns the value of a header, and whether the message has it.
func (m *Message) Header(name string) (string, bool) {
	value, ok := m.headers[name]

	return value, ok
}

// OnTopic sets the topic the message is published to.
func (m *Message) OnTopic(topic string) *Message {
	m.topic = topic

	return m
}

// OnPartition sets the partition the message is published to.
func (m *Message) OnPartition(partition int32) *Message {
	m.partition = partition

	return m
}

// WithKey sets the key of the message.
func (m *Message) WithKey(key string) *Message {
	m.key = key

	return m
}

// WithBody sets the body of the message. The serializer of the connection
// turns it into bytes when the message is sent, as JSON by default.
func (m *Message) WithBody(body any) *Message {
	m.body = body

	return m
}

// WithHeaders replaces the headers of the message. The message keeps its id.
func (m *Message) WithHeaders(headers map[string]string) *Message {
	m.headers = maps.Clone(headers)
	if m.headers == nil {
		m.headers = map[string]string{}
	}

	return m
}

// WithHeader sets a single header of the message.
func (m *Message) WithHeader(name, value string) *Message {
	m.headers[name] = value

	return m
}

// WithID replaces the id of the message, such as to keep the id of a message
// it is forwarded from.
func (m *Message) WithID(id string) *Message {
	m.id = id

	return m
}

// clone returns a copy of m that doesn't share its headers.
func (m *Message) clone() *Message {
	c := *m
	c.headers = maps.Clone(m.headers)

	return &c
}

// ConsumerMessage is a message read from Kafka, which consumers pass to their
// handlers. Tests may build one to give to the Kafka fake:
//
//	&kafka.ConsumerMessage{Topic: "orders", Body: map[string]any{"id": 1}}
type ConsumerMessage struct {
	// Topic is the topic the message was read from.
	Topic string
	// Partition is the partition the message was read from.
	Partition int32
	// Offset is the position of the message in its partition.
	Offset int64
	// Timestamp is when the message was produced, or appended to the log,
	// depending on the topic's configuration.
	Timestamp time.Time
	// Key is the key of the message.
	Key string
	// Headers are the headers of the message, including its id.
	Headers map[string]string
	// Payload is the message as it was read from Kafka, before it was
	// deserialized.
	Payload []byte
	// Body is the message deserialized by the consumer's deserializer, such
	// as a map[string]any for a JSON object. Use [BodyAs] to read it into a
	// type of your own.
	Body any
	// Attempts is how many times the handler received the message, including
	// this time. It is 1 the first time, and grows with each retry.
	Attempts int

	idKey string
}

// ID returns the id of the message, read from its headers.
func (m *ConsumerMessage) ID() string {
	key := m.idKey
	if key == "" {
		key = defaultMessageIDKey
	}

	return m.Headers[key]
}

// withAttempts returns a copy of m holding the given attempt number, with
// headers of its own, so the headers middleware change in one attempt don't
// leak into the next one.
func (m *ConsumerMessage) withAttempts(attempts int) *ConsumerMessage {
	c := *m
	c.Attempts = attempts
	c.Headers = maps.Clone(m.Headers)

	return &c
}

// BodyAs returns the body of a consumed message as a T, such as a struct of
// your own:
//
//	order, err := kafka.BodyAs[Order](message)
//
// A JSON payload is decoded into T directly. Otherwise, the deserialized body
// is converted to T through JSON.
func BodyAs[T any](m *ConsumerMessage) (T, error) {
	var value T
	if body, ok := m.Body.(T); ok {
		return body, nil
	}
	if len(m.Payload) > 0 && json.Valid(m.Payload) {
		err := json.Unmarshal(m.Payload, &value)

		return value, err
	}
	encoded, err := json.Marshal(m.Body)
	if err != nil {
		return value, err
	}
	err = json.Unmarshal(encoded, &value)

	return value, err
}
