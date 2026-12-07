package kafka

import (
	"context"
	"encoding/json"
	"maps"
	"time"

	"github.com/google/uuid"

	"github.com/mateusjunges/laravel-kafka-go/internal/fake"
)

// fakeState is the state of the Kafka fake that kafkatest installs.
type fakeState = fake.State[*Message, *ConsumerMessage]

func init() {
	fake.Install = func(ctx context.Context, state any) bool {
		return from(ctx).fake.CompareAndSwap(nil, state.(*fakeState))
	}
}

// fakeMessages returns the messages faked consumers receive, and whether the
// application is faked.
func (m *manager) fakeMessages() ([]*ConsumerMessage, bool) {
	state := m.fake.Load()
	if state == nil {
		return nil, false
	}

	return state.Messages(), true
}

// consumeFake handles the messages given to the fake, in order, as a real
// consumer would, through retries, the failure callbacks, the dead letter
// queue and stopping on failure. Once there are no messages left, it stops as
// if the partitions were empty.
func (c *Consumer) consumeFake(ctx context.Context, messages []*ConsumerMessage) error {
	c.faked = true

	for _, given := range messages {
		c.checkSignals()
		if c.messageLimitReached() || c.stopRequested.Load() || ctx.Err() != nil {
			break
		}
		for _, callback := range c.config.before {
			callback(ctx, c)
		}
		c.consumed.Add(1)

		message := c.fakeMessage(given)
		dispatch(ctx, StartedConsumingMessage{Message: message, Consumer: c})

		var err error
		if message.Body == nil && len(message.Payload) > 0 {
			message.Body, err = c.config.deserializer.Deserialize(ctx, message)
		}
		if err != nil {
			err = c.handleFailed(ctx, message, err, nil)
		} else {
			err = c.process(ctx, message, nil)
		}
		if err != nil {
			return err
		}

		for _, callback := range c.config.after {
			callback(ctx, c)
		}
	}

	if !c.messageLimitReached() && ctx.Err() == nil {
		c.requestStop(StopEmpty)
	}
	c.stopped(ctx, time.Now())

	return nil
}

// fakeMessage returns a copy of a message given to the fake, with an id.
func (c *Consumer) fakeMessage(given *ConsumerMessage) *ConsumerMessage {
	message := *given
	message.idKey = c.config.idKey
	message.Headers = maps.Clone(given.Headers)
	if message.Headers == nil {
		message.Headers = map[string]string{}
	}
	if _, ok := message.Headers[c.config.idKey]; !ok {
		message.Headers[c.config.idKey] = uuid.NewString()
	}
	if message.Attempts == 0 {
		message.Attempts = 1
	}

	return &message
}

// fakePayload returns what a faked consumer sends to the dead letter queue
// for a message given without a payload: its body as JSON.
func fakePayload(message *ConsumerMessage) []byte {
	if len(message.Payload) > 0 || message.Body == nil {
		return message.Payload
	}
	if body, ok := message.Body.(string); ok {
		return []byte(body)
	}
	payload, _ := json.Marshal(message.Body)

	return payload
}
