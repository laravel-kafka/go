package kafka

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	laravel "go.laravel.com"
	"go.laravel.com/laraveltest"
)

func producerCluster(t *testing.T) *ckafka.MockCluster {
	t.Helper()
	cluster, err := ckafka.NewMockCluster(1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)

	return cluster
}

func TestProducerOptionsThatRequireOneClient(t *testing.T) {
	cluster := producerCluster(t)
	ctx := laraveltest.New(t, laravel.Options{}).Context()
	for _, test := range []struct {
		key   string
		value any
	}{
		{"linger.ms", 0},
		{"linger.ms", 20},
		{"queue.buffering.max.ms", 15},
		{"transactional.id", "payments"},
		{"statistics.interval.ms", time.Second},
	} {
		for _, shared := range []bool{false, true} {
			cfg := NewConnectionConfig(cluster.BootstrapServers())
			if shared {
				cfg.Options[test.key] = test.value
			} else {
				cfg.Producer.Options[test.key] = test.value
			}
			conn := &connection{name: "orders", config: &cfg}
			producer, err := conn.producer(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if producer.synchronous != nil {
				t.Errorf("%s=%v (shared=%v) enabled a second client", test.key, test.value, shared)
			}
			producer.close()
		}
	}
}

func TestSuccessReportsCannotBeSuppressedForSyncSends(t *testing.T) {
	cluster := producerCluster(t)
	ctx := laraveltest.New(t, laravel.Options{}).Context()
	for key, value := range map[string]bool{"delivery.report.only.error": true, "go.delivery.reports": false} {
		cfg := NewConnectionConfig(cluster.BootstrapServers())
		cfg.Producer.Options[key] = value
		conn := &connection{name: "orders", config: &cfg}
		if p, err := conn.producer(ctx); err == nil {
			p.close()
			t.Fatalf("%s=%t can discard sync acknowledgments in a mixed batch", key, value)
		}
	}
}

func TestCanceledSyncSendStillReportsDeliveryWithOneClient(t *testing.T) {
	cluster := producerCluster(t)
	ctx := laraveltest.New(t, laravel.Options{}).Context()
	cfg := NewConnectionConfig(cluster.BootstrapServers())
	cfg.Producer.Options["linger.ms"] = 50
	reports := make(chan DeliveryReport, 1)
	cfg.OnDeliveryReport = func(_ context.Context, report DeliveryReport) {
		reports <- report
	}
	conn := &connection{name: "orders", config: &cfg}
	p, err := conn.producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	message := NewMessage().OnTopic("orders")
	if err := p.ProduceSync(ctx, message, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want cancellation", err)
	}
	select {
	case report := <-reports:
		if report.Err != nil || report.MessageID != message.ID() {
			t.Fatalf("unexpected report %+v", report)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("missing report after cancellation")
	}
}

func TestSyncSendFallsBackIfTheSecondClientCannotStart(t *testing.T) {
	cluster := producerCluster(t)
	ctx := laraveltest.New(t, laravel.Options{}).Context()
	cfg := NewConnectionConfig(cluster.BootstrapServers())
	conn := &connection{name: "orders", config: &cfg}
	p, err := conn.producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)
	broken := NewConnectionConfig(cluster.BootstrapServers())
	broken.Producer.Options["invalid.option"] = true
	p.synchronous.config = &broken

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var senders sync.WaitGroup
	for range 8 {
		senders.Go(func() {
			if err := p.ProduceSync(ctx, NewMessage().OnTopic("orders"), nil); err != nil {
				t.Error(err)
			}
		})
	}
	senders.Wait()
	if p.synchronous.client != nil {
		t.Fatal("expected the main client to deliver the message")
	}
}

func TestAsyncTrafficReturnsToBatchingAfterAnImmediateSend(t *testing.T) {
	queues := topicQueues{topics: make(map[string]topicQueue)}
	if !queues.reserveImmediate("orders") {
		t.Fatal("expected an immediate send on an idle topic")
	}
	drained := queues.reserveMain("orders")
	if drained == nil || queues.reserveImmediate("orders") {
		t.Fatal("new sends should queue behind the switch to batching")
	}
	if queues.reserveMain("invoices") != nil {
		t.Fatal("an unrelated topic waited for orders")
	}
	queues.release("orders", true)
	select {
	case <-drained:
	default:
		t.Fatal("async send still blocked after the immediate delivery")
	}
	if queues.reserveMain("orders") != nil || queues.reserveImmediate("orders") {
		t.Fatal("ongoing traffic should stay on the batching client")
	}
	queues.release("orders", false)
	queues.release("orders", false)
	if !queues.reserveImmediate("orders") {
		t.Fatal("idle topic did not allow immediate sends again")
	}
}

func TestOnlyThePendingBatchOnTheSyncTopicCanFlushEarly(t *testing.T) {
	cluster := producerCluster(t)
	if err := cluster.CreateTopic("orders", 1, 1); err != nil {
		t.Fatal(err)
	}
	cfg := NewConnectionConfig(cluster.BootstrapServers())
	conn := &connection{name: "orders", config: &cfg}
	ctx, cancel := context.WithTimeout(laraveltest.New(t, laravel.Options{}).Context(), 5*time.Second)
	defer cancel()
	p, err := conn.producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)

	flush := p.flushBatch
	calls := 0
	p.flushBatch = func(timeout int) int {
		calls++
		if timeout < 2 {
			t.Error("the poll is too short to start a native flush")
		}
		if calls == 1 {
			// A sender that reserved before this flush must not start another.
			p.tryFlushBatch(ctx, "orders")
			// New traffic during the flush should restore normal batching
			// until the queue drains.
			p.queues.reserveMain("orders")
			p.queues.release("orders", false)
		}

		return flush(timeout)
	}
	send := func(want int) {
		t.Helper()
		if err := p.ProduceSync(ctx, NewMessage().OnTopic("orders"), nil); err != nil {
			t.Fatal(err)
		}
		if calls != want {
			t.Fatalf("got %d early flushes, want %d", calls, want)
		}
	}
	send(0)
	// Hold reservations so delivery timing cannot change which topics
	// have earlier messages queued when ProduceSync runs.
	p.queues.reserveMain("orders")
	p.queues.reserveMain("invoices")
	send(0)
	p.queues.release("invoices", false)
	send(1)
	send(1)
	p.queues.release("orders", false)
	// An unrelated send on the immediate client cannot be flushed here.
	if !p.queues.reserveImmediate("audit") {
		t.Fatal("expected audit to use the immediate client")
	}
	p.queues.reserveMain("orders")
	send(2)
	p.queues.release("orders", false)
	p.queues.release("audit", true)
	p.Client()
	p.queues.reserveMain("orders")
	send(2)
	p.queues.release("orders", false)
}

func TestEarlyFlushNeedsTimeAndSpaceForReports(t *testing.T) {
	cluster := producerCluster(t)
	client, err := ckafka.NewProducer(&ckafka.ConfigMap{
		"bootstrap.servers":      cluster.BootstrapServers(),
		"go.events.channel.size": 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	p := &Producer{client: client, queues: &topicQueues{topics: make(map[string]topicQueue)}}
	p.flushBatch = func(int) int {
		t.Fatal("unexpected early flush")
		return 0
	}
	p.queues.reserveMain("orders")
	p.queues.reserveMain("orders")
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	p.tryFlushBatch(canceled, "orders")
	short, stop := context.WithTimeout(context.Background(), time.Millisecond)
	defer stop()
	p.tryFlushBatch(short, "orders")
	p.queues.reserveMain("orders")
	p.tryFlushBatch(context.Background(), "orders")
}

func TestPublishedListenerCanEnqueueOnTheSameTopic(t *testing.T) {
	cluster := producerCluster(t)
	cfg := NewConnectionConfig(cluster.BootstrapServers())
	conn := &connection{name: "orders", config: &cfg}
	var p *Producer
	queued := make(chan error, 1)
	listener := laravel.Listen(func(ctx context.Context, event MessagePublished) error {
		if event.Message.Body() == "paid" {
			queued <- p.Produce(ctx, NewMessage().OnTopic("orders").WithBody("shipped"), nil)
		}
		return nil
	})
	app := laraveltest.New(t, laravel.Options{Listeners: []laravel.Listener{listener}})
	ctx, cancel := context.WithTimeout(app.Context(), 5*time.Second)
	defer cancel()
	var err error
	p, err = conn.producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)

	// The listener runs before ProduceSync starts reading its own report.
	if err := p.ProduceSync(ctx, NewMessage().OnTopic("orders").WithBody("paid"), nil); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-queued:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSyncClientIsLazySharedAndReplacedIndependently(t *testing.T) {
	cluster := producerCluster(t)
	if err := cluster.CreateTopic("orders", 1, 1); err != nil {
		t.Fatal(err)
	}
	ctx := laraveltest.New(t, laravel.Options{}).Context()
	cfg := NewConnectionConfig(cluster.BootstrapServers())
	cfg.OnError = func(context.Context, error) {}
	delivered := make(chan struct{})
	var firstReport sync.Once
	cfg.OnDeliveryReport = func(context.Context, DeliveryReport) {
		firstReport.Do(func() { close(delivered) })
	}
	conn := &connection{name: "default", config: &cfg, idKey: defaultMessageIDKey}
	p, err := conn.producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)

	order := NewMessage().OnTopic("orders").WithBody("paid")
	if err := p.Produce(ctx, order, nil); err != nil {
		t.Fatal(err)
	}
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	// Flush can finish while the last report is still being handled. Wait
	// for the topic to be free before testing the first immediate send.
	select {
	case <-delivered:
	case <-time.After(5 * time.Second):
		t.Fatal("missing delivery report for the queued message")
	}
	if p.synchronous == nil || p.synchronous.client != nil {
		t.Fatal("expected the sync client to be available but unopened")
	}

	var senders sync.WaitGroup
	for range 8 {
		senders.Go(func() {
			if err := p.ProduceSync(ctx, order, nil); err != nil {
				t.Error(err)
			}
		})
	}
	senders.Wait()
	first := p.synchronous.client
	if first == nil {
		t.Fatal("synchronous sends did not open their client")
	}
	if err := p.ProduceSync(ctx, order, nil); err != nil || p.synchronous.client != first {
		t.Fatalf("synchronous send did not reuse the client: %v", err)
	}
	if code := first.client.TestFatalError(ckafka.ErrFatal, "fatal"); code != ckafka.ErrNoError {
		t.Fatal(code)
	}
	if err := p.ProduceSync(ctx, order, nil); err != nil {
		t.Fatal(err)
	}
	second := p.synchronous.client
	if first == second || p.HasFatalError() {
		t.Fatal("only the failed synchronous client should be replaced")
	}
	p.close()
	if !second.client.IsClosed() {
		t.Fatal("the sync client remained open after the main client closed")
	}
}

func TestFlushIncludesCanceledSynchronousSends(t *testing.T) {
	cluster := producerCluster(t)
	if err := cluster.SetBrokerDown(1); err != nil {
		t.Fatal(err)
	}
	ctx := laraveltest.New(t, laravel.Options{}).Context()
	cfg := NewConnectionConfig(cluster.BootstrapServers())
	cfg.Producer.FlushTimeout = 20 * time.Millisecond
	cfg.Producer.FlushRetries = 1
	conn := &connection{name: "default", config: &cfg, idKey: defaultMessageIDKey}
	p, err := conn.producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := p.ProduceSync(canceled, NewMessage().OnTopic("orders"), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context cancellation", err)
	}
	var pending *CouldNotPublishError
	// Len also counts pending events and requests, including broker errors.
	if err := p.Flush(ctx); !errors.As(err, &pending) || pending.Undelivered < 1 {
		t.Fatalf("got %v, want at least one outstanding delivery", err)
	}
	if err := p.Produce(ctx, NewMessage().OnTopic("invoices"), nil); err != nil {
		t.Fatal(err)
	}
	if err := p.Flush(ctx); !errors.As(err, &pending) || pending.Undelivered < 2 {
		t.Fatalf("got %v, want at least one outstanding delivery on each client", err)
	}
}

func TestUnreportedSyncDeliveryDoesNotBlockTheTopicAfterClose(t *testing.T) {
	cluster := producerCluster(t)
	if err := cluster.SetBrokerDown(1); err != nil {
		t.Fatal(err)
	}
	ctx := laraveltest.New(t, laravel.Options{}).Context()
	cfg := NewConnectionConfig(cluster.BootstrapServers())
	cfg.OnError = func(context.Context, error) {}
	conn := &connection{name: "orders", config: &cfg}
	p, err := conn.producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)

	delivery := make(chan ckafka.Event, 1)
	if err := p.produce(ctx, NewMessage().OnTopic("orders"), nil, delivery); err != nil {
		t.Fatal(err)
	}
	// Skip the purge and flush to simulate shutdown with an unserved report.
	syncClient := p.synchronous.activeProducer()
	syncClient.client.Close()
	select {
	case event := <-delivery:
		if event != nil {
			t.Fatalf("expected a missing report, got %v", event)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("synchronous sender still waiting after client closed")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := p.Produce(ctx, NewMessage().OnTopic("orders"), nil); err != nil {
		t.Fatalf("topic still blocked after close: %v", err)
	}
}
