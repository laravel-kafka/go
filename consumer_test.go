package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.laravel.com/eventtest"

	"go.laravelkafka.com"
)

// recorder records the messages a handler receives, failing with the errors
// it is given, in order.
type recorder struct {
	mu       sync.Mutex
	messages []*kafka.ConsumerMessage
	failures []error
}

func (r *recorder) Handle(_ context.Context, message *kafka.ConsumerMessage, _ *kafka.Consumer) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.messages = append(r.messages, message)
	if len(r.failures) == 0 {
		return nil
	}
	err := r.failures[0]
	r.failures = r.failures[1:]

	return err
}

func (r *recorder) bodies() []any {
	r.mu.Lock()
	defer r.mu.Unlock()

	var bodies []any
	for _, message := range r.messages {
		bodies = append(bodies, message.Body)
	}

	return bodies
}

func values(bodies ...string) []*ckafka.Message {
	var messages []*ckafka.Message
	for _, body := range bodies {
		messages = append(messages, &ckafka.Message{Value: []byte(body)})
	}

	return messages
}

func TestConsumersPassEachMessageToTheirHandler(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", &ckafka.Message{
		Key:     []byte("1"),
		Value:   []byte(`{"id":1}`),
		Headers: []ckafka.Header{{Key: "source", Value: []byte("checkout")}},
	})
	client := cluster.app(nil)
	handler := &recorder{}

	consumer, err := kafka.NewConsumer("orders").WithGroupID("orders").WithHandler(handler).StopAfterMessages(1).Build(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := consumer.Consume(client.Context()); err != nil {
		t.Fatal(err)
	}

	if len(handler.messages) != 1 {
		t.Fatalf("handled %d messages, want 1", len(handler.messages))
	}
	message := handler.messages[0]
	if message.Topic != "orders" || message.Key != "1" || message.Headers["source"] != "checkout" || message.Attempts != 1 {
		t.Errorf("got %+v", message)
	}
	if message.Body.(map[string]any)["id"] != float64(1) || string(message.Payload) != `{"id":1}` {
		t.Errorf("got body %v and payload %s", message.Body, message.Payload)
	}
	if message.ID() == "" {
		t.Error("the message has no id")
	}
	if consumer.ConsumedMessagesCount() != 1 {
		t.Errorf("counted %d messages", consumer.ConsumedMessagesCount())
	}
}

func TestTheMessageLimitIsCountedAgainOnEachCallToConsume(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1", "2", "3")...)
	client := cluster.app(nil)
	handler := &recorder{}

	consumer, err := kafka.NewConsumer("orders").WithGroupID("orders").WithHandler(handler).StopAfterMessages(1).Build(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := consumer.Consume(client.Context()); err != nil {
			t.Fatal(err)
		}
	}

	if got := handler.bodies(); !slices.Equal(got, []any{float64(1), float64(2)}) {
		t.Errorf("handled %v, want one message per call", got)
	}
	if consumer.ConsumedMessagesCount() != 1 {
		t.Errorf("counted %d messages, want the messages of the last call", consumer.ConsumedMessagesCount())
	}
}

func TestHandledMessagesAreCommitted(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1", "2")...)
	client := cluster.app(nil)

	first := &recorder{}
	consume(t, client.Context(), kafka.NewConsumer("orders").WithGroupID("orders").WithHandler(first).StopAfterMessages(1))
	second := &recorder{}
	consume(t, client.Context(), kafka.NewConsumer("orders").WithGroupID("orders").WithHandler(second).StopWhenEmpty())

	if got := slices.Concat(first.bodies(), second.bodies()); !slices.Equal(got, []any{float64(1), float64(2)}) {
		t.Errorf("handled %v, want each message once", got)
	}
}

func TestConsumersStopWhenEmpty(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1", "2", "3")...)
	client := cluster.app(nil)
	events := eventtest.New(client, eventtest.Only(kafka.ConsumerStopped{}))
	handler := &recorder{}

	consume(t, client.Context(), kafka.NewConsumer("orders").WithHandler(handler).StopWhenEmpty())

	if got := handler.bodies(); len(got) != 3 {
		t.Errorf("handled %v, want the three messages", got)
	}
	events.AssertDispatched(func(e kafka.ConsumerStopped) bool { return e.Reason == kafka.StopEmpty && e.Err == nil })
}

func TestFailedMessagesAreRetried(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1")...)
	client := cluster.app(nil)
	events := eventtest.New(client, eventtest.Only(kafka.RetryingMessage{}, kafka.MessageConsumed{}))
	handler := &recorder{failures: []error{errors.New("first"), errors.New("second")}}

	consume(t, client.Context(), kafka.NewConsumer("orders").WithHandler(handler).RetryFailedMessages(2, time.Millisecond).StopAfterMessages(1))

	var attempts []int
	for _, message := range handler.messages {
		attempts = append(attempts, message.Attempts)
	}
	if !slices.Equal(attempts, []int{1, 2, 3}) {
		t.Errorf("got attempts %v", attempts)
	}
	events.AssertDispatchedTimes[kafka.RetryingMessage](2)
	events.AssertDispatched(func(e kafka.MessageConsumed) bool { return e.Message.Attempts == 3 })
}

func TestRetriesStopWhenTheErrorDoesntMatch(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1")...)
	client := cluster.app(nil)
	permanent := errors.New("permanent")
	handler := &recorder{failures: []error{permanent}}

	consumer, err := kafka.NewConsumer("orders").
		WithHandler(handler).
		RetryFailedMessagesWhen(3, func(err error) bool { return !errors.Is(err, permanent) }).
		StopAfterMessages(1).
		Build(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	err = consumer.Consume(client.Context())

	if !errors.Is(err, permanent) || len(handler.messages) != 1 {
		t.Errorf("got %v after %d attempts", err, len(handler.messages))
	}
}

func TestAFailedMessageStopsTheConsumerWithoutCommittingIt(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1", "2")...)
	client := cluster.app(nil)
	events := eventtest.New(client, eventtest.Only(kafka.MessageFailed{}, kafka.ConsumerStopped{}))
	failure := errors.New("the order is invalid")
	var failed []error

	consumer, err := kafka.NewConsumer("orders").
		WithGroupID("orders").
		WithHandler(&recorder{failures: []error{failure}}).
		OnMessageFailed(func(_ context.Context, _ *kafka.ConsumerMessage, err error) error {
			failed = append(failed, err)

			return nil
		}).
		Build(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	err = consumer.Consume(client.Context())

	var stopped *kafka.StoppedOnFailureError
	if !errors.As(err, &stopped) || !errors.Is(err, failure) || stopped.Message.Offset != 0 {
		t.Fatalf("got %v, want a StoppedOnFailureError", err)
	}
	if len(failed) != 1 || !errors.Is(failed[0], failure) {
		t.Errorf("the failure callback received %v", failed)
	}
	events.AssertDispatchedTimes[kafka.MessageFailed](1)
	events.AssertDispatched(func(e kafka.ConsumerStopped) bool { return e.Reason == kafka.StopFailed && errors.Is(e.Err, failure) })
	client.AssertReported(failure)

	again := &recorder{}
	consume(t, client.Context(), kafka.NewConsumer("orders").WithGroupID("orders").WithHandler(again).StopAfterMessages(1))
	if got := again.bodies(); !slices.Equal(got, []any{float64(1)}) {
		t.Errorf("the next consumer handled %v, want the failed message again", got)
	}
}

func TestFailedMessagesCanBeSkipped(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1", "2")...)
	client := cluster.app(nil)
	events := eventtest.New(client, eventtest.Only(kafka.MessageSkipped{}))
	handler := &recorder{failures: []error{errors.New("invalid")}}

	consume(t, client.Context(), kafka.NewConsumer("orders").WithHandler(handler).SkipFailedMessages().StopAfterMessages(2))

	if got := handler.bodies(); !slices.Equal(got, []any{float64(1), float64(2)}) {
		t.Errorf("handled %v", got)
	}
	events.AssertDispatchedTimes[kafka.MessageSkipped](1)
}

type missingCustomer struct{}

func (missingCustomer) Error() string { return "the customer is missing" }

func (missingCustomer) DLQHeaders() map[string]string {
	return map[string]string{"customer_id": "42"}
}

func TestFailedMessagesAreSentToTheDeadLetterQueue(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders", "orders-dlq")
	cluster.produce("orders", &ckafka.Message{
		Key:     []byte("1"),
		Value:   []byte(`{"id":1}`),
		Headers: []ckafka.Header{{Key: "source", Value: []byte("checkout")}},
	})
	cluster.produce("orders", values("2")...)
	client := cluster.app(nil)
	events := eventtest.New(client, eventtest.Only(kafka.MessageSentToDLQ{}))
	handler := &recorder{failures: []error{fmt.Errorf("storing the order: %w", missingCustomer{})}}

	consume(t, client.Context(), kafka.NewConsumer("orders").WithGroupID("orders").WithHandler(handler).WithDLQ().StopAfterMessages(2))

	if got := handler.bodies(); len(got) != 2 {
		t.Errorf("handled %v, want the consumer to carry on after the failed message", got)
	}
	dead := cluster.read("orders-dlq", 1)[0]
	if string(dead.Key) != "1" || string(dead.Value) != `{"id":1}` || header(dead, "source") != "checkout" {
		t.Errorf("got %+v", dead)
	}
	published := map[string]string{}
	for _, h := range dead.Headers {
		published[h.Key] = string(h.Value)
	}
	want := map[string]string{
		"source":                         "checkout",
		"customer_id":                    "42",
		kafka.DLQHeaderOriginalTopic:     "orders",
		kafka.DLQHeaderOriginalPartition: "0",
		kafka.DLQHeaderOriginalOffset:    "0",
		kafka.DLQHeaderConsumerGroup:     "orders",
		kafka.DLQHeaderAttempts:          "1",
		kafka.DLQHeaderErrorType:         "kafka_test.missingCustomer",
		kafka.DLQHeaderErrorMessage:      "storing the order: the customer is missing",
		kafka.DLQHeaderErrorCode:         "0",
	}
	for name, value := range want {
		if published[name] != value {
			t.Errorf("header %s = %q, want %q", name, published[name], value)
		}
	}
	if _, err := strconv.ParseInt(published[kafka.DLQHeaderOriginalTimestamp], 10, 64); err != nil {
		t.Errorf("original timestamp %q: %v", published[kafka.DLQHeaderOriginalTimestamp], err)
	}
	if _, err := strconv.ParseInt(published[kafka.DLQHeaderFailedAt], 10, 64); err != nil {
		t.Errorf("failed at %q: %v", published[kafka.DLQHeaderFailedAt], err)
	}
	events.AssertDispatched(func(e kafka.MessageSentToDLQ) bool {
		return e.Topic == "orders-dlq" && e.Key == "1" && maps.Equal(e.Headers, published)
	})
}

func TestTheDeadLetterQueueOfATransactionalConnectionNeedsNoTransaction(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders", "orders-dlq")
	cluster.produce("orders", values("1")...)
	client := cluster.app(func(cfg *kafka.Config) {
		conn := cfg.Connections["default"]
		conn.Options = map[string]any{"transactional.id": "orders"}
		conn.Producer.Options["transactional.id"] = "orders"
		cfg.Connections["default"] = conn
	})
	handler := &recorder{failures: []error{errors.New("the order is invalid")}}

	consume(t, client.Context(), kafka.NewConsumer("orders").WithHandler(handler).WithDLQ().StopAfterMessages(1))

	if dead := cluster.read("orders-dlq", 1)[0]; string(dead.Value) != "1" {
		t.Errorf("got %+v", dead)
	}
}

func TestHeadersChangedByMiddlewareStayWithTheirAttempt(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders", "orders-dlq")
	cluster.produce("orders", &ckafka.Message{
		Value:   []byte(`{"id":1}`),
		Headers: []ckafka.Header{{Key: "source", Value: []byte("checkout")}},
	})
	client := cluster.app(nil)
	var seen []string
	handler := &recorder{failures: []error{errors.New("first"), errors.New("second")}}

	consume(t, client.Context(), kafka.NewConsumer("orders").
		WithMiddleware(func(ctx context.Context, message *kafka.ConsumerMessage, next kafka.Next) error {
			seen = append(seen, message.Headers["attempts"])
			message.Headers["attempts"] += "+"
			message.Headers["source"] = "middleware"

			return next(ctx, message)
		}).
		WithHandler(handler).
		RetryFailedMessages(1).
		WithDLQ().
		StopAfterMessages(1))

	if !slices.Equal(seen, []string{"", ""}) {
		t.Errorf("middleware saw the attempts header %q, want each attempt to start from the headers read from Kafka", seen)
	}
	dead := cluster.read("orders-dlq", 1)[0]
	if header(dead, "source") != "checkout" || header(dead, "attempts") != "" {
		t.Errorf("got headers %v, want the headers read from Kafka", dead.Headers)
	}
}

func TestMessagesThatCantBeDeserializedFailWithoutReachingTheHandler(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("{")...)
	client := cluster.app(nil)
	handler := &recorder{}

	consumer, err := kafka.NewConsumer("orders").WithHandler(handler).Build(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	err = consumer.Consume(client.Context())

	if err == nil || !strings.Contains(err.Error(), "not valid JSON") || len(handler.messages) != 0 {
		t.Errorf("got %v with %d handled messages", err, len(handler.messages))
	}
}

func TestPanicsFailTheMessage(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1")...)
	client := cluster.app(nil)

	consumer, err := kafka.NewConsumer("orders").
		WithHandlerFunc(func(context.Context, *kafka.ConsumerMessage, *kafka.Consumer) error { panic("boom") }).
		Build(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	err = consumer.Consume(client.Context())

	var panicked *kafka.PanicError
	if !errors.As(err, &panicked) || panicked.Value != "boom" {
		t.Errorf("got %v, want a PanicError", err)
	}
}

func TestMiddlewareRunInOrderAfterTheSharedOnes(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1")...)
	var calls []string
	trace := func(name string) kafka.Middleware {
		return func(ctx context.Context, message *kafka.ConsumerMessage, next kafka.Next) error {
			calls = append(calls, name)

			return next(ctx, message)
		}
	}
	client := cluster.app(func(cfg *kafka.Config) {
		cfg.ConsumerMiddleware = []kafka.Middleware{trace("shared")}
		cfg.ConfigureConsumers = []func(*kafka.ConsumerBuilder){
			func(b *kafka.ConsumerBuilder) { b.WithMiddleware(trace("configured")) },
		}
	})

	consume(t, client.Context(), kafka.NewConsumer("orders").
		WithMiddleware(trace("first"), trace("second")).
		WithHandlerFunc(func(context.Context, *kafka.ConsumerMessage, *kafka.Consumer) error {
			calls = append(calls, "handler")

			return nil
		}).
		StopAfterMessages(1))

	if want := []string{"shared", "configured", "first", "second", "handler"}; !slices.Equal(calls, want) {
		t.Errorf("got %v, want %v", calls, want)
	}
}

func TestMessagesCanBeCommittedManually(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1", "2")...)
	client := cluster.app(nil)

	consume(t, client.Context(), kafka.NewConsumer("orders").
		WithGroupID("orders").
		WithAutoCommit(false).
		WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
			return consumer.CommitMessage(ctx, message)
		}).
		StopAfterMessages(1))

	next := &recorder{}
	consume(t, client.Context(), kafka.NewConsumer("orders").WithGroupID("orders").WithHandler(next).StopAfterMessages(1))
	if got := next.bodies(); !slices.Equal(got, []any{float64(2)}) {
		t.Errorf("handled %v, want the message after the committed one", got)
	}
}

func TestAssignedPartitionsAreReadFromTheirOffset(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1", "2", "3")...)
	client := cluster.app(nil)
	handler := &recorder{}

	consume(t, client.Context(), kafka.NewConsumer().
		AssignPartitions(kafka.Partition("orders", 0).At(1)).
		WithHandler(handler).
		StopWhenEmpty())

	if got := handler.bodies(); !slices.Equal(got, []any{float64(2), float64(3)}) {
		t.Errorf("handled %v", got)
	}
}

func TestPartitionCallbacksReceiveTheAssignment(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t)
	cluster.createTopic("orders", 2)
	cluster.produce("orders", values("1")...)
	client := cluster.app(nil)
	events := eventtest.New(client, eventtest.Only(kafka.PartitionsAssigned{}))
	var assigned []kafka.TopicPartition

	consume(t, client.Context(), kafka.NewConsumer("orders").
		ResolveOffsetsUsing(func(_ context.Context, partitions []kafka.TopicPartition) ([]kafka.TopicPartition, error) {
			for i := range partitions {
				partitions[i].Offset = kafka.OffsetBeginning
			}

			return partitions, nil
		}).
		OnPartitionsAssigned(func(_ context.Context, partitions []kafka.TopicPartition, _ *kafka.Consumer) {
			assigned = partitions
		}).
		StopAfterMessages(1))

	if len(assigned) != 2 || assigned[0].Offset != kafka.OffsetBeginning {
		t.Errorf("got %v", assigned)
	}
	events.AssertDispatched(func(e kafka.PartitionsAssigned) bool { return len(e.Partitions) == 2 })
}

func TestConsumersStopWhenTheirContextEnds(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	client := cluster.app(nil)
	events := eventtest.New(client, eventtest.Only(kafka.ConsumerStopped{}))
	ctx, cancel := context.WithTimeout(client.Context(), 500*time.Millisecond)
	defer cancel()

	consume(t, ctx, kafka.NewConsumer("orders"))

	events.AssertDispatched(func(e kafka.ConsumerStopped) bool { return e.Reason == kafka.StopSignal })
}

func TestConsumersCanBeStoppedFromTheirHandler(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1", "2")...)
	client := cluster.app(nil)
	events := eventtest.New(client, eventtest.Only(kafka.ConsumerStopped{}))
	handled := 0
	stopped := false

	consume(t, client.Context(), kafka.NewConsumer("orders").
		WithHandlerFunc(func(_ context.Context, _ *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
			handled++
			consumer.StopConsuming()

			return nil
		}).
		OnStopConsuming(func(context.Context, *kafka.Consumer) { stopped = true }))

	if handled != 1 || !stopped {
		t.Errorf("handled %d messages, stop callback called: %v", handled, stopped)
	}
	events.AssertDispatched(func(e kafka.ConsumerStopped) bool { return e.Reason == kafka.StopRequested })
}

func TestInvalidConsumersFailToBuild(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil)

	tests := map[string]struct {
		builder *kafka.ConsumerBuilder
		want    string
	}{
		"no topics":              {kafka.NewConsumer(), "has no topics"},
		"dlq without name":       {kafka.NewConsumer().AssignPartitions().WithDLQ(), "dead letter queue"},
		"empty dlq topic":        {kafka.NewConsumer("orders").WithDLQTopic(""), `WithDLQTopic(""): the dead letter queue topic can't be blank: call WithDLQ to name it after the first topic`},
		"blank dlq topic":        {kafka.NewConsumer("orders").WithDLQTopic("  "), `WithDLQTopic("  ")`},
		"negative retries":       {kafka.NewConsumer("orders").RetryFailedMessages(-1), "can be negative"},
		"no message limit":       {kafka.NewConsumer("orders").StopAfterMessages(0), "StopAfterMessages(0): the consumer can only stop after at least 1 message"},
		"negative message limit": {kafka.NewConsumer("orders").StopAfterMessages(-1), "StopAfterMessages(-1)"},
		"no time limit":          {kafka.NewConsumer("orders").StopAfter(0), "StopAfter(0s): the consumer can only stop after a positive time"},
		"negative time limit":    {kafka.NewConsumer("orders").StopAfter(-time.Second), "StopAfter(-1s)"},
		"rebalance and partition callbacks": {
			kafka.NewConsumer("orders").
				OnRebalance(func(context.Context, *ckafka.Consumer, ckafka.Event) error { return nil }).
				OnPartitionsAssigned(func(context.Context, []kafka.TopicPartition, *kafka.Consumer) {}),
			"can't be combined",
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := test.builder.Build(client.Context())

			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("got %v, want an error containing %q", err, test.want)
			}
		})
	}
}

func TestTheDeadLetterQueueIsNamedAfterTheFirstTopic(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil)

	consumer, err := kafka.NewConsumer("orders", "payments").WithDLQ().Build(client.Context())

	if err != nil || consumer.DLQ() != "orders-dlq" {
		t.Errorf("got %v, %v", consumer, err)
	}
}

// consume builds the consumer and consumes until it stops, failing the test
// on an error.
func consume(t *testing.T, ctx context.Context, builder *kafka.ConsumerBuilder) {
	t.Helper()

	consumer, err := builder.Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := consumer.Consume(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestConsumersAreNamedAfterTheirTopics(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil)

	consumer, err := kafka.NewConsumer("orders", "payments").Build(client.Context())
	if err != nil || consumer.Name() != "orders,payments" {
		t.Errorf("got %v, %v", consumer.Name(), err)
	}

	consumer, err = kafka.NewConsumer().AssignPartitions(kafka.Partition("orders", 0), kafka.Partition("orders", 1)).Build(client.Context())
	if err != nil || consumer.Name() != "orders" {
		t.Errorf("got %v, %v", consumer.Name(), err)
	}
}

func TestAPanicInARebalanceCallbackIsReported(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1")...)
	client := cluster.app(nil)
	handler := &recorder{}

	consume(t, client.Context(), kafka.NewConsumer("orders").
		OnPartitionsAssigned(func(context.Context, []kafka.TopicPartition, *kafka.Consumer) { panic("boom") }).
		WithHandler(handler).
		StopAfterMessages(1))

	if len(handler.messages) != 1 {
		t.Errorf("handled %d messages, want the consumer to carry on", len(handler.messages))
	}
}
