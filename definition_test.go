package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"

	"go.laravelkafka.com"
	"go.laravelkafka.com/kafkatest"
)

// StoreOrder is a consumer definition, recording the orders it handles.
type StoreOrder struct {
	mu     sync.Mutex
	orders []any
	failed []error
	fail   error
}

func (*StoreOrder) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{Topics: []string{"orders"}, Group: "orders", DLQ: "orders-dlq"}
}

func (s *StoreOrder) Handle(_ context.Context, message *kafka.ConsumerMessage, _ *kafka.Consumer) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.orders = append(s.orders, message.Body)

	return s.fail
}

func (s *StoreOrder) Failed(_ context.Context, _ *kafka.ConsumerMessage, err error) error {
	s.failed = append(s.failed, err)

	return nil
}

func (*StoreOrder) Configure(builder *kafka.ConsumerBuilder) {
	builder.WithOption("fetch.min.bytes", 1)
}

type namedConsumer struct{ name string }

func (n namedConsumer) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{Name: n.name, Topics: []string{"payments"}}
}

func (namedConsumer) Handle(context.Context, *kafka.ConsumerMessage, *kafka.Consumer) error {
	return nil
}

func TestDefinitionsAreNamedAfterTheirType(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil)

	consumer, err := kafka.ConsumerFor(&StoreOrder{}).Build(client.Context())

	if err != nil || consumer.Name() != "store-order" || consumer.GroupID() != "orders" || consumer.DLQ() != "orders-dlq" {
		t.Errorf("got %v, %v", consumer, err)
	}
}

// dlqConsumer is a definition with the given dead letter queue topic, which
// configure may change on the builder.
type dlqConsumer struct {
	dlq       string
	configure func(builder *kafka.ConsumerBuilder)
}

func (d dlqConsumer) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{Topics: []string{"orders"}, DLQ: d.dlq}
}

func (dlqConsumer) Handle(context.Context, *kafka.ConsumerMessage, *kafka.Consumer) error {
	return nil
}

func (d dlqConsumer) Configure(builder *kafka.ConsumerBuilder) {
	if d.configure != nil {
		d.configure(builder)
	}
}

func TestTheDeadLetterQueueOfADefinitionIsItsTopic(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil)

	tests := map[string]struct {
		definition dlqConsumer
		want       string
	}{
		"topic":   {dlqConsumer{dlq: "orders-failed"}, "orders-failed"},
		"none":    {dlqConsumer{}, ""},
		"default": {dlqConsumer{configure: func(builder *kafka.ConsumerBuilder) { builder.WithDLQ() }}, "orders-dlq"},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			consumer, err := kafka.ConsumerFor(test.definition).Build(client.Context())

			if err != nil || consumer.DLQ() != test.want {
				t.Errorf("got %v, %v, want %q", consumer, err, test.want)
			}
		})
	}
}

func TestDefinitionsRejectABlankDeadLetterQueue(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil)

	_, err := kafka.ConsumerFor(dlqConsumer{dlq: "  "}).Build(client.Context())

	if err == nil || !strings.Contains(err.Error(), "the dead letter queue topic can't be blank") {
		t.Errorf("got %v", err)
	}
}

func TestTheConsumeCommandRunsADefinitionByName(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders", "orders-dlq")
	cluster.produce("orders", values(`{"id":1}`, `{"id":2}`)...)
	store := &StoreOrder{}
	client := cluster.app(func(cfg *kafka.Config) {
		cfg.Consumers = []kafka.Definition{store}
	})

	client.Command("kafka:consume store-order --stop-when-empty").
		AssertSuccessful().
		AssertErrorOutputContains("Consuming `orders` with `store-order`. Press Ctrl+C to stop.").
		AssertErrorOutputContains("orders [0] 0").
		AssertErrorOutputContains("orders [0] 1").
		AssertErrorOutputContains("No messages left.")

	if len(store.orders) != 2 {
		t.Errorf("handled %v", store.orders)
	}
}

func TestTheFailedMethodIsNotifiedOfFailedMessages(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders", "orders-dlq")
	cluster.produce("orders", values(`{"id":1}`)...)
	failure := errors.New("invalid")
	store := &StoreOrder{fail: failure}
	client := cluster.app(func(cfg *kafka.Config) {
		cfg.Consumers = []kafka.Definition{store}
	})

	client.Command("kafka:consume store-order --max-messages=1").
		AssertSuccessful().
		AssertErrorOutputContains("orders [0] 0 sent to the dead letter queue").
		AssertErrorOutputContains("invalid").
		AssertErrorOutputContains("Handled 1 message.")

	if len(store.failed) != 1 || !errors.Is(store.failed[0], failure) {
		t.Errorf("got %v", store.failed)
	}
	if got := cluster.read("orders-dlq", 1); string(got[0].Value) != `{"id":1}` {
		t.Errorf("got %s in the dead letter queue", got[0].Value)
	}
}

// RejectOrder is a consumer definition without a dead letter queue, failing
// every order.
type RejectOrder struct{}

func (RejectOrder) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{Topics: []string{"orders"}, Group: "orders"}
}

func (RejectOrder) Handle(context.Context, *kafka.ConsumerMessage, *kafka.Consumer) error {
	return errors.New("the order is invalid")
}

func TestTheConsumeCommandFailsOnceWhenAMessageStopsTheConsumer(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values(`{"id":1}`)...)
	var mu sync.Mutex
	var reported []error
	client := cluster.app(func(cfg *kafka.Config) {
		cfg.Consumers = []kafka.Definition{RejectOrder{}}
	}, laraveltest.OptionFunc(func(_ testing.TB, options *laravel.Options) {
		options.Errors.Report = func(_ context.Context, err error) {
			mu.Lock()
			defer mu.Unlock()
			reported = append(reported, err)
		}
	}))

	result := client.Command("kafka:consume reject-order").
		AssertExitCode(1).
		AssertErrorOutputContains("orders [0] 0 failed").
		AssertErrorOutputContains("the consumer stopped on the message at offset 0 of orders [0], which failed: the order is invalid")

	var stopped *kafka.StoppedOnFailureError
	if !errors.As(result.Err, &stopped) {
		t.Errorf("got %v, want a StoppedOnFailureError", result.Err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(reported) != 1 || !strings.Contains(reported[0].Error(), "the order is invalid") {
		t.Errorf("reported %v, want the failed message once", reported)
	}
}

func TestTheConsumeCommandFailsForUnknownConsumers(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil)

	client.Command("kafka:consume missing").AssertFailed().AssertErrorOutputContains("consumer `missing` isn't defined")
}

func TestTheConsumeCommandFailsForLimitsBelowOne(t *testing.T) {
	t.Parallel()

	for _, test := range []struct{ option, value string }{
		{"max-messages", "0"},
		{"max-messages", "-1"},
		{"max-messages", "abc"},
		{"max-messages", "2abc"},
		{"max-messages", ""},
		{"max-time", "0"},
		{"max-time", "1.5"},
	} {
		t.Run(test.option+"="+test.value, func(t *testing.T) {
			t.Parallel()
			store := &StoreOrder{}
			client := newApp(t, func(cfg *kafka.Config) {
				cfg.Consumers = []kafka.Definition{store}
			})

			client.Command(fmt.Sprintf("kafka:consume store-order --%s=%s", test.option, test.value)).
				AssertFailed().
				AssertErrorOutputContains(fmt.Sprintf("the `--%s` option must be a whole number of at least 1, `%s` given", test.option, test.value))

			if len(store.orders) != 0 {
				t.Errorf("handled %v", store.orders)
			}
		})
	}
}

func TestTheConsumersCommandListsTheDefinitions(t *testing.T) {
	t.Parallel()
	client := newApp(t, func(cfg *kafka.Config) {
		cfg.Consumers = []kafka.Definition{&StoreOrder{}, namedConsumer{name: "payments"}}
	}, laraveltest.Env(map[string]string{"KAFKA_CONSUMER_GROUP_ID": "shop"}))

	client.Command("kafka:consumers").
		AssertSuccessful().
		AssertOutputContains("store-order").
		AssertOutputContains("orders").
		AssertOutputContains("payments").
		AssertOutputContains("shop")
}

func TestConsumerNamesMustBeUnique(t *testing.T) {
	_, err := laravel.New(laravel.Options{
		Config: laraveltest.Config(),
		Env:    config.NewEnv(nil),
		Packages: []laravel.Package{kafka.New(func(cfg *kafka.Config, _ *config.Env) {
			cfg.Consumers = []kafka.Definition{namedConsumer{name: "a"}, namedConsumer{name: "a"}}
		})},
	})

	if err == nil || !strings.Contains(err.Error(), `two Kafka consumers are named "a"`) {
		t.Errorf("got %v", err)
	}
}

// retriedConsumer is a definition whose handler always fails, recording the
// attempts of the messages it receives.
type retriedConsumer struct {
	tries    int
	attempts []int
}

func (r *retriedConsumer) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{Topics: []string{"orders"}, Tries: r.tries}
}

func (*retriedConsumer) ShouldSkipFailedMessage(error) bool {
	return true
}

func (r *retriedConsumer) Handle(_ context.Context, message *kafka.ConsumerMessage, _ *kafka.Consumer) error {
	r.attempts = append(r.attempts, message.Attempts)

	return errors.New("invalid")
}

func TestDefinitionsHandleAFailedMessageAsManyTimesAsTheyTry(t *testing.T) {
	t.Parallel()

	for tries, want := range map[int][]int{0: {1}, 1: {1}, 3: {1, 2, 3}} {
		t.Run(fmt.Sprint(tries), func(t *testing.T) {
			t.Parallel()
			cluster := newCluster(t, "orders")
			cluster.produce("orders", values("1")...)
			client := cluster.app(nil)
			definition := &retriedConsumer{tries: tries}

			consume(t, client.Context(), kafka.ConsumerFor(definition).StopAfterMessages(1))

			if !slices.Equal(definition.attempts, want) {
				t.Errorf("got attempts %v, want %v", definition.attempts, want)
			}
		})
	}
}

func TestDefinitionsMustTryEachMessageAtLeastOnce(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil)

	_, err := kafka.ConsumerFor(&retriedConsumer{tries: -1}).Build(client.Context())

	if err == nil || !strings.Contains(err.Error(), `the Tries of the consumer "retried-consumer" is -1: a consumer must try each message at least once`) {
		t.Errorf("got %v", err)
	}
}

// skippingConsumer is a definition whose handler fails for the messages whose
// body is "fail", with an error naming the attempt, and which skips the
// failures for which skip returns true.
type skippingConsumer struct {
	tries   int
	dlq     string
	skip    func(err error) bool
	handled []any
	asked   []error
}

func (s *skippingConsumer) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{Topics: []string{"orders"}, Tries: s.tries, DLQ: s.dlq}
}

func (s *skippingConsumer) Handle(_ context.Context, message *kafka.ConsumerMessage, _ *kafka.Consumer) error {
	s.handled = append(s.handled, message.Body)
	if message.Body == "fail" {
		return fmt.Errorf("attempt %d: %w", message.Attempts, errInvalidOrder)
	}

	return nil
}

func (s *skippingConsumer) ShouldSkipFailedMessage(err error) bool {
	s.asked = append(s.asked, err)

	return s.skip(err)
}

var errInvalidOrder = errors.New("invalid order")

func consumeFaked(t *testing.T, definition kafka.Definition, bodies ...any) error {
	t.Helper()
	client := newApp(t, nil)
	messages := make([]*kafka.ConsumerMessage, len(bodies))
	for i, body := range bodies {
		messages[i] = &kafka.ConsumerMessage{Topic: "orders", Offset: int64(i), Body: body}
	}
	kafkatest.New(t, client).ShouldReceiveMessages(messages...)

	consumer, err := kafka.ConsumerFor(definition).Build(client.Context())
	if err != nil {
		t.Fatal(err)
	}

	return consumer.Consume(client.Context())
}

func TestDefinitionsDecideWhichFailedMessagesAreSkipped(t *testing.T) {
	t.Parallel()
	definition := &skippingConsumer{skip: func(err error) bool { return errors.Is(err, errInvalidOrder) }}

	err := consumeFaked(t, definition, "fail", "works")

	if err != nil || len(definition.handled) != 2 {
		t.Errorf("got %v, handled %v", err, definition.handled)
	}
	if len(definition.asked) != 1 || !errors.Is(definition.asked[0], errInvalidOrder) {
		t.Errorf("asked %v", definition.asked)
	}
}

func TestDefinitionsStopWhenTheyDoNotSkipTheFailure(t *testing.T) {
	t.Parallel()
	definition := &skippingConsumer{skip: func(error) bool { return false }}

	err := consumeFaked(t, definition, "fail", "works")

	var stopped *kafka.StoppedOnFailureError
	if !errors.As(err, &stopped) || !errors.Is(err, errInvalidOrder) || len(definition.handled) != 1 {
		t.Errorf("got %v, handled %v", err, definition.handled)
	}
}

func TestDefinitionsAreAskedToSkipOnceAfterTheLastTry(t *testing.T) {
	t.Parallel()
	definition := &skippingConsumer{tries: 3, skip: func(error) bool { return true }}

	if err := consumeFaked(t, definition, "fail"); err != nil {
		t.Fatal(err)
	}

	if len(definition.handled) != 3 || len(definition.asked) != 1 || !strings.HasPrefix(definition.asked[0].Error(), "attempt 3:") {
		t.Errorf("handled %v, asked %v", definition.handled, definition.asked)
	}
}

func TestDefinitionsAreNotAskedToSkipMessagesSentToTheDeadLetterQueue(t *testing.T) {
	t.Parallel()
	definition := &skippingConsumer{dlq: "orders-dlq", skip: func(error) bool { return false }}

	if err := consumeFaked(t, definition, "fail"); err != nil {
		t.Fatal(err)
	}

	if len(definition.asked) != 0 {
		t.Errorf("asked %v", definition.asked)
	}
}

// failingConsumer is a definition without a ShouldSkipFailedMessage method,
// whose handler always fails.
type failingConsumer struct{}

func (failingConsumer) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{Topics: []string{"orders"}}
}

func (failingConsumer) Handle(context.Context, *kafka.ConsumerMessage, *kafka.Consumer) error {
	return errInvalidOrder
}

func TestDefinitionsDoNotSkipFailedMessagesByDefault(t *testing.T) {
	t.Parallel()

	err := consumeFaked(t, failingConsumer{}, "fail")

	var stopped *kafka.StoppedOnFailureError
	if !errors.As(err, &stopped) {
		t.Errorf("got %v", err)
	}
}
