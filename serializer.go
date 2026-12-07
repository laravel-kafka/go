package kafka

import (
	"context"
	"encoding/json"
	"fmt"
)

// Serializer turns the body of a message into the bytes published to Kafka.
// Set it on a connection with [ProducerConfig.Serializer], or on a single
// message with [PendingMessage.UsingSerializer].
type Serializer interface {
	Serialize(ctx context.Context, message *Message) ([]byte, error)
}

// Deserializer turns the bytes read from Kafka into the body of a consumed
// message. Set it on a connection with [ConsumerConfig.Deserializer], or on a
// consumer with [ConsumerBuilder.UsingDeserializer]. A message that can't be
// deserialized fails without reaching the handler.
type Deserializer interface {
	Deserialize(ctx context.Context, message *ConsumerMessage) (any, error)
}

// JSONSerializer encodes the body of messages as JSON, the default. A nil
// body is published as an empty payload, a tombstone.
type JSONSerializer struct{}

// Serialize encodes the body of message as JSON.
func (JSONSerializer) Serialize(_ context.Context, message *Message) ([]byte, error) {
	if message.Body() == nil {
		return nil, nil
	}

	return json.Marshal(message.Body())
}

// JSONDeserializer decodes the payload of messages from JSON, the default.
// Objects become a map[string]any, and an empty payload a nil body.
type JSONDeserializer struct{}

// Deserialize decodes the payload of message from JSON.
func (JSONDeserializer) Deserialize(_ context.Context, message *ConsumerMessage) (any, error) {
	if len(message.Payload) == 0 {
		return nil, nil
	}
	var body any
	if err := json.Unmarshal(message.Payload, &body); err != nil {
		return nil, fmt.Errorf("kafka: the message at offset %d of %s [%d] is not valid JSON: %w", message.Offset, message.Topic, message.Partition, err)
	}

	return body, nil
}

// RawSerializer publishes bodies that already are bytes or strings as they
// are, and fails for other bodies.
type RawSerializer struct{}

// Serialize returns the body of message as bytes.
func (RawSerializer) Serialize(_ context.Context, message *Message) ([]byte, error) {
	switch body := message.Body().(type) {
	case nil:
		return nil, nil
	case []byte:
		return body, nil
	case string:
		return []byte(body), nil
	default:
		return nil, fmt.Errorf("kafka: the raw serializer publishes []byte and string bodies, not %T", body)
	}
}

// RawDeserializer gives handlers the payload of messages as a string.
type RawDeserializer struct{}

// Deserialize returns the payload of message as a string.
func (RawDeserializer) Deserialize(_ context.Context, message *ConsumerMessage) (any, error) {
	return string(message.Payload), nil
}
