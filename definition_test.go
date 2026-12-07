package kafka_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"

	"github.com/mateusjunges/laravel-kafka-go"
)

// StoreOrder is a consumer definition, recording the orders it handles.
type StoreOrder struct {
	mu     sync.Mutex
	orders []any
	failed []error
	fail   error
}

func (*StoreOrder) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{Topics: []string{"orders"}, Group: "orders", DLQ: true}
}

func (s *StoreOrder) Handle(_ context.Context, message *kafka.ConsumerMessage, _ *kafka.Consumer) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.orders = append(s.orders, message.Body)

	return s.fail
}

func (s *StoreOrder) Failed(_ context.Context, _ *kafka.ConsumerMessage, err error) {
	s.failed = append(s.failed, err)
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
		AssertErrorOutputContains("Consuming orders with the store-order consumer.").
		AssertErrorOutputContains("stopped: empty")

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

	client.Command("kafka:consume store-order --max-messages=1").AssertSuccessful()

	if len(store.failed) != 1 || !errors.Is(store.failed[0], failure) {
		t.Errorf("got %v", store.failed)
	}
	if got := cluster.read("orders-dlq", 1); string(got[0].Value) != `{"id":1}` {
		t.Errorf("got %s in the dead letter queue", got[0].Value)
	}
}

func TestTheConsumeCommandStopsOnShutdownSignals(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	client := cluster.app(func(cfg *kafka.Config) {
		cfg.Consumers = []kafka.Definition{&StoreOrder{}}
	})

	client.Command("kafka:consume store-order", laraveltest.Signal(os.Interrupt)).
		AssertSuccessful().
		AssertErrorOutputContains("stopped: signal")
}

func TestTheConsumeCommandFailsForUnknownConsumers(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil)

	client.Command("kafka:consume missing").AssertFailed().AssertErrorOutputContains(`there is no consumer named "missing"`)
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
		Packages: []laravel.Package{kafka.New(func(cfg *kafka.Config) {
			cfg.Consumers = []kafka.Definition{namedConsumer{name: "a"}, namedConsumer{name: "a"}}
		})},
	})

	if err == nil || !strings.Contains(err.Error(), `two Kafka consumers are named "a"`) {
		t.Errorf("got %v", err)
	}
}
