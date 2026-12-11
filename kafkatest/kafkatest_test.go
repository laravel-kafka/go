package kafkatest_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/eventtest"
	"go.laravel.com/laraveltest"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	"go.laravelkafka.com"
	"go.laravelkafka.com/kafkatest"
)

type order struct {
	ID    int `json:"id"`
	Total int `json:"total"`
}

// StoreOrder records the orders it handles.
type StoreOrder struct {
	mu     sync.Mutex
	orders []order
	fail   error
}

func (*StoreOrder) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{Topics: []string{"orders"}, Tries: 2, DLQ: "orders-dlq"}
}

func (s *StoreOrder) Handle(_ context.Context, message *kafka.ConsumerMessage, _ *kafka.Consumer) error {
	o, err := kafka.BodyAs[order](message)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.orders = append(s.orders, o)

	return s.fail
}

func newApp(t *testing.T, store *StoreOrder, configure ...func(cfg *kafka.Config)) *laraveltest.Client {
	t.Helper()

	return laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{kafka.New(func(cfg *kafka.Config, _ *config.Env) {
			cfg.Consumers = []kafka.Definition{store}
			for _, change := range configure {
				change(cfg)
			}
		})},
		Routes: laravel.Routes{
			Bare: func(route *routing.Router, _ *config.Config) {
				route.Post("/orders", func(r *web.Request) *web.Response {
					err := kafka.Publish("orders").WithKey("1").WithBody(order{ID: 1, Total: 2500}).Send(r)
					if err != nil {
						return web.Fail(err)
					}

					return web.Text("ok")
				})
			},
		},
	})
}

func TestPublishedMessagesAreRecorded(t *testing.T) {
	client := newApp(t, &StoreOrder{})
	published := kafkatest.New(t, client)

	client.Post("/orders", nil).AssertOK()

	published.
		AssertPublished().
		AssertPublishedTimes(1).
		AssertPublishedOn("orders", func(m *kafka.Message) bool { return m.Key() == "1" }).
		AssertPublishedOnTimes("orders", 1).
		AssertPublished(kafkatest.Like(kafka.NewMessage().WithKey("1").WithBody(map[string]int{"id": 1, "total": 2500}))).
		AssertNotPublished(func(m *kafka.Message) bool { return m.Key() == "2" }).
		AssertNothingPublishedOn("payments")
}

func TestUnconfiguredConnectionsCanBeUsed(t *testing.T) {
	client := newApp(t, &StoreOrder{})
	published := kafkatest.New(t, client)

	if err := kafka.Use("analytics").Publish("page-views").WithBody(1).Send(client.Context()); err != nil {
		t.Fatal(err)
	}

	published.AssertPublishedOn("page-views")
}

func TestAssertionsReportFailures(t *testing.T) {
	client := newApp(t, &StoreOrder{})
	recorder := &failures{TB: t}
	published := kafkatest.New(recorder, client)

	if err := kafka.Publish("orders").WithBody(1).Send(client.Context()); err != nil {
		t.Fatal(err)
	}

	published.
		AssertPublishedOn("payments").
		AssertPublishedTimes(2).
		AssertNothingPublished().
		AssertNothingPublishedOn("orders").
		AssertNotPublished(func(*kafka.Message) bool { return true })

	want := []string{
		`The expected message was not published on the "payments" topic.`,
		"Kafka published 1 messages instead of 2.",
		"1 messages were published unexpectedly.",
		`Kafka published 1 messages on the "orders" topic unexpectedly.`,
		"The unexpected message was published.",
	}
	if strings.Join(recorder.errors, "\n") != strings.Join(want, "\n") {
		t.Errorf("got failures:\n%s", strings.Join(recorder.errors, "\n"))
	}
}

func TestFakedConsumersHandleTheGivenMessages(t *testing.T) {
	store := &StoreOrder{}
	client := newApp(t, store)
	kafkatest.New(t, client).ShouldReceiveMessages(
		&kafka.ConsumerMessage{Topic: "orders", Body: map[string]any{"id": 1, "total": 100}},
		&kafka.ConsumerMessage{Topic: "orders", Payload: []byte(`{"id":2,"total":200}`)},
	)

	client.Command("kafka:consume store-order").AssertSuccessful().AssertErrorOutputContains("No messages left.")

	if fmt.Sprint(store.orders) != "[{1 100} {2 200}]" {
		t.Errorf("handled %v", store.orders)
	}
}

func TestFakedConsumersGoThroughTheFailurePipeline(t *testing.T) {
	store := &StoreOrder{fail: errors.New("invalid")}
	client := newApp(t, store)
	events := eventtest.New(client, eventtest.Only(kafka.RetryingMessage{}, kafka.MessageSentToDLQ{}))
	kafkatest.New(t, client).ShouldReceiveMessages(&kafka.ConsumerMessage{Topic: "orders", Body: map[string]any{"id": 1}})

	client.Command("kafka:consume store-order").AssertSuccessful()

	events.AssertDispatchedTimes[kafka.RetryingMessage](1)
	events.AssertDispatched(func(e kafka.MessageSentToDLQ) bool {
		_, hasTimestamp := e.Headers[kafka.DLQHeaderOriginalTimestamp]

		return e.Topic == "orders-dlq" && string(e.Payload) == `{"id":1}` &&
			e.Headers[kafka.DLQHeaderOriginalTopic] == "orders" &&
			e.Headers[kafka.DLQHeaderOriginalPartition] == "0" &&
			e.Headers[kafka.DLQHeaderOriginalOffset] == "0" &&
			e.Headers[kafka.DLQHeaderConsumerGroup] != "" &&
			e.Headers[kafka.DLQHeaderAttempts] == "2" &&
			e.Headers[kafka.DLQHeaderFailedAt] != "" &&
			e.Headers[kafka.DLQHeaderErrorType] == "*errors.errorString" &&
			e.Headers[kafka.DLQHeaderErrorMessage] == "invalid" &&
			e.Headers[kafka.DLQHeaderErrorCode] == "0" &&
			// Messages given to the fake have no timestamp, unless the test sets one.
			!hasTimestamp
	})
}

func TestFakedConsumersRecordTheirDeadLettersAsPublished(t *testing.T) {
	store := &StoreOrder{fail: errors.New("invalid")}
	client := newApp(t, store)
	fake := kafkatest.New(t, client).ShouldReceiveMessages(
		&kafka.ConsumerMessage{
			Topic:   "orders",
			Offset:  7,
			Key:     "order-1",
			Headers: map[string]string{"x-trace": "trace", "laravel-kafka::message-id": "order-1-id"},
			Body:    map[string]any{"id": 1},
		},
	)

	client.Command("kafka:consume store-order").AssertSuccessful()

	fake.AssertPublishedOnTimes("orders-dlq", 1, func(message *kafka.Message) bool {
		body, _ := message.Body().(map[string]any)
		headers := message.Headers()

		return body["id"] == 1 &&
			message.ID() == "order-1-id" &&
			message.Key() == "order-1" &&
			headers["x-trace"] == "trace" &&
			headers[kafka.DLQHeaderOriginalTopic] == "orders" &&
			headers[kafka.DLQHeaderOriginalOffset] == "7" &&
			headers[kafka.DLQHeaderAttempts] == "2" &&
			headers[kafka.DLQHeaderErrorMessage] == "invalid"
	})
	fake.AssertNothingPublishedOn("orders")
}

func TestFakedConsumersRecordTheirDeadLettersOnTransactionalConnections(t *testing.T) {
	store := &StoreOrder{fail: errors.New("invalid")}
	client := newApp(t, store, func(cfg *kafka.Config) {
		cfg.Connections["default"].Producer.Options["transactional.id"] = "orders"
	})
	events := eventtest.New(client, eventtest.Only(kafka.MessageSentToDLQ{}))
	fake := kafkatest.New(t, client).ShouldReceiveMessages(&kafka.ConsumerMessage{Topic: "orders", Body: map[string]any{"id": 1}})

	client.Command("kafka:consume store-order").AssertSuccessful()

	// Like the dead letter queue producer of a real consumer, the fake doesn't
	// require a transaction to record dead letters.
	fake.AssertPublishedOnTimes("orders-dlq", 1)
	events.AssertDispatchedTimes[kafka.MessageSentToDLQ](1)
}

func TestFakedConsumersStopOnFailureWithoutADeadLetterQueue(t *testing.T) {
	client := newApp(t, &StoreOrder{})
	kafkatest.New(t, client).ShouldReceiveMessages(&kafka.ConsumerMessage{Topic: "orders", Body: "not an order"})

	consumer, err := kafka.NewConsumer("orders").
		WithHandlerFunc(func(context.Context, *kafka.ConsumerMessage, *kafka.Consumer) error { return errors.New("invalid") }).
		Build(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	err = consumer.Consume(client.Context())

	var stopped *kafka.StoppedOnFailureError
	if !errors.As(err, &stopped) {
		t.Errorf("got %v", err)
	}
}

func TestFakedConsumersCountTheMessageLimitAgainOnEachCallToConsume(t *testing.T) {
	client := newApp(t, &StoreOrder{})
	kafkatest.New(t, client).ShouldReceiveMessages(
		&kafka.ConsumerMessage{Topic: "orders", Body: "first"},
		&kafka.ConsumerMessage{Topic: "orders", Body: "second", Offset: 1},
	)

	var handled []any
	consumer, err := kafka.NewConsumer("orders").
		WithHandlerFunc(func(_ context.Context, message *kafka.ConsumerMessage, _ *kafka.Consumer) error {
			handled = append(handled, message.Body)

			return nil
		}).
		StopAfterMessages(1).
		Build(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := consumer.Consume(client.Context()); err != nil {
			t.Fatal(err)
		}
	}

	// Faked consumers replay their messages from the first one on each call.
	if fmt.Sprint(handled) != "[first first]" {
		t.Errorf("handled %v", handled)
	}
	if consumer.ConsumedMessagesCount() != 1 {
		t.Errorf("counted %d messages", consumer.ConsumedMessagesCount())
	}
}

func TestTransactionsRunTheirCallbackWhenFaked(t *testing.T) {
	client := newApp(t, &StoreOrder{})
	published := kafkatest.New(t, client)

	err := kafka.Use("").Transaction(client.Context(), func(ctx context.Context) error {
		return kafka.Publish("payments").WithBody(1).Send(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}

	published.AssertPublishedOn("payments")
}

// failures records the errors of assertions instead of failing the test.
type failures struct {
	testing.TB
	errors []string
}

func (f *failures) Helper() {}

func (f *failures) Error(args ...any) { f.errors = append(f.errors, fmt.Sprint(args...)) }

func (f *failures) Errorf(format string, args ...any) {
	f.errors = append(f.errors, fmt.Sprintf(format, args...))
}
