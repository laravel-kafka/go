// Package kafkatest replaces Kafka with a [Fake] in an application under
// test. The fake records the messages the application publishes instead of
// sending them, and gives its consumers the messages you choose:
//
//	func TestPlacingAnOrderPublishesIt(t *testing.T) {
//		client := tests.New(t)
//		published := kafkatest.New(t, client)
//
//		client.Post("/orders", url.Values{"total": {"2500"}}).AssertRedirect("/orders")
//
//		published.AssertPublishedOn("orders", func(m *kafka.Message) bool {
//			return m.Body().(map[string]any)["total"] == 2500
//		})
//	}
package kafkatest

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"testing"

	"github.com/mateusjunges/laravel-kafka-go"
	"github.com/mateusjunges/laravel-kafka-go/internal/fake"
)

// Fake records the messages an application publishes, and holds the messages
// its consumers receive. Create and install one with [New]. Fake is safe for
// concurrent use.
type Fake struct {
	t     testing.TB
	state *fake.State[*kafka.Message, *kafka.ConsumerMessage]
}

// New installs a [Fake] in the application client tests, and returns it.
// Every connection of the application is faked, including connections that
// aren't configured, so tests don't need Kafka. Assertions on the fake report
// failures to t, and New fails t if the application has a fake already.
func New(t testing.TB, client interface{ Context() context.Context }) *Fake {
	t.Helper()

	f := &Fake{t: t, state: &fake.State[*kafka.Message, *kafka.ConsumerMessage]{}}
	if !fake.Install(client.Context(), f.state) {
		t.Fatal("kafkatest.New: the application has a Kafka fake already: keep the fake the first call returned, and assert on it")
	}

	return f
}

// ShouldReceiveMessages gives messages to the application's consumers, which
// handle them in order, as real consumers would: through their middleware,
// retries, failure callbacks, dead letter queue and stopping on failure.
// Every consumer receives every message. Once a consumer handled them all, it
// stops as if its partitions were empty.
func (f *Fake) ShouldReceiveMessages(messages ...*kafka.ConsumerMessage) *Fake {
	f.state.Receive(messages...)

	return f
}

// Published returns the messages the application published, in order.
func (f *Fake) Published() []*kafka.Message {
	return f.state.Published()
}

// Like returns a function that matches the messages with the same key,
// headers and body as expected, ignoring their ids, for the assertions:
//
//	published.AssertPublished(kafkatest.Like(kafka.NewMessage().WithBody(order)))
func Like(expected *kafka.Message) func(message *kafka.Message) bool {
	return func(message *kafka.Message) bool {
		return message.Key() == expected.Key() &&
			maps.Equal(message.Headers(), expected.Headers()) &&
			sameBody(message.Body(), expected.Body())
	}
}

// sameBody compares two bodies as their JSON, as the PHP package does.
func sameBody(a, b any) bool {
	encodedA, errA := json.Marshal(a)
	encodedB, errB := json.Marshal(b)

	return errA == nil && errB == nil && bytes.Equal(encodedA, encodedB)
}

// AssertPublished asserts that a message matching every match function was
// published.
func (f *Fake) AssertPublished(match ...func(message *kafka.Message) bool) *Fake {
	f.t.Helper()

	if len(f.published("", match)) == 0 {
		f.t.Error("The expected message was not published.")
	}

	return f
}

// AssertPublishedTimes asserts that the given number of messages matching
// every match function were published.
func (f *Fake) AssertPublishedTimes(times int, match ...func(message *kafka.Message) bool) *Fake {
	f.t.Helper()

	if count := len(f.published("", match)); count != times {
		f.t.Errorf("Kafka published %d messages instead of %d.", count, times)
	}

	return f
}

// AssertPublishedOn asserts that a message matching every match function was
// published on topic.
func (f *Fake) AssertPublishedOn(topic string, match ...func(message *kafka.Message) bool) *Fake {
	f.t.Helper()

	if len(f.published(topic, match)) == 0 {
		f.t.Errorf("The expected message was not published on the %q topic.", topic)
	}

	return f
}

// AssertPublishedOnTimes asserts that the given number of messages matching
// every match function were published on topic.
func (f *Fake) AssertPublishedOnTimes(topic string, times int, match ...func(message *kafka.Message) bool) *Fake {
	f.t.Helper()

	if count := len(f.published(topic, match)); count != times {
		f.t.Errorf("Kafka published %d messages on the %q topic instead of %d.", count, topic, times)
	}

	return f
}

// AssertNotPublished asserts that no message matching every match function
// was published.
func (f *Fake) AssertNotPublished(match ...func(message *kafka.Message) bool) *Fake {
	f.t.Helper()

	if len(match) == 0 {
		f.t.Error("AssertNotPublished needs a match function: use AssertNothingPublished to assert that no message was published.")

		return f
	}
	if len(f.published("", match)) > 0 {
		f.t.Error("The unexpected message was published.")
	}

	return f
}

// AssertNothingPublished asserts that no message was published.
func (f *Fake) AssertNothingPublished() *Fake {
	f.t.Helper()

	if count := len(f.state.Published()); count > 0 {
		f.t.Errorf("%d messages were published unexpectedly.", count)
	}

	return f
}

// AssertNothingPublishedOn asserts that no message was published on topic.
func (f *Fake) AssertNothingPublishedOn(topic string) *Fake {
	f.t.Helper()

	if count := len(f.published(topic, nil)); count > 0 {
		f.t.Errorf("Kafka published %d messages on the %q topic unexpectedly.", count, topic)
	}

	return f
}

// published returns the published messages on topic, or on any topic for an
// empty one, matching every match function.
func (f *Fake) published(topic string, match []func(message *kafka.Message) bool) []*kafka.Message {
	var found []*kafka.Message
	for _, message := range f.state.Published() {
		if topic != "" && message.Topic() != topic {
			continue
		}
		matches := true
		for _, m := range match {
			if !m(message) {
				matches = false

				break
			}
		}
		if matches {
			found = append(found, message)
		}
	}

	return found
}
