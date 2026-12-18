package kafka_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.laravel.com/eventtest"

	"go.laravelkafka.com"
)

func TestPublishedMessagesAreDeliveredWhenFlushed(t *testing.T) {
	cluster := newCluster(t, "orders")
	client := cluster.app(nil)
	ctx := client.Context()

	message := kafka.Publish("orders").
		WithKey("42").
		WithHeader("source", "checkout").
		WithBody(map[string]any{"id": 42, "status": "paid"})
	id := message.Message().ID()

	if err := message.Send(ctx); err != nil {
		t.Fatal(err)
	}
	if err := kafka.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	got := cluster.read("orders", 1)[0]
	if string(got.Key) != "42" || string(got.Value) != `{"id":42,"status":"paid"}` {
		t.Errorf("got key %q and value %q", got.Key, got.Value)
	}
	if header(got, "source") != "checkout" || header(got, "laravel-kafka::message-id") != id {
		t.Errorf("got headers %v, want the source and the id %s", got.Headers, id)
	}
}

func TestSyncMessagesAreDeliveredWhenSent(t *testing.T) {
	cluster := newCluster(t, "orders")
	client := cluster.app(nil)
	events := eventtest.New(client, eventtest.Only(kafka.MessageDelivered{}, kafka.MessagePublished{}, kafka.PublishingMessage{}))

	err := kafka.PublishSync("orders").WithKey("1").WithBody("paid").Send(client.Context())
	if err != nil {
		t.Fatal(err)
	}

	events.AssertDispatchedTimes[kafka.PublishingMessage](1)
	events.AssertDispatchedTimes[kafka.MessagePublished](1)
	events.AssertDispatched(func(e kafka.MessageDelivered) bool {
		return e.Topic == "orders" && e.Key == "1" && e.Connection == "default" && e.MessageID != ""
	})
	if got := cluster.read("orders", 1)[0]; string(got.Value) != `"paid"` {
		t.Errorf("got value %q", got.Value)
	}
}

func TestMessagesThatCantBeDeliveredFailWhenSentSynchronously(t *testing.T) {
	cluster := newCluster(t, "orders")
	client := cluster.app(func(cfg *kafka.Config) {
		cfg.Connections["default"].Producer.Options["message.timeout.ms"] = 300
	})
	events := eventtest.New(client, eventtest.Only(kafka.MessageDeliveryFailed{}))
	if err := cluster.mock.SetBrokerDown(1); err != nil {
		t.Fatal(err)
	}

	err := kafka.PublishSync("orders").WithBody("paid").Send(client.Context())

	if err == nil {
		t.Fatal("the message was delivered")
	}
	events.AssertDispatched(func(e kafka.MessageDeliveryFailed) bool {
		return e.Topic == "orders" && string(e.Payload) == `"paid"` && e.Err != nil
	})
}

func TestQueuedMessagesThatCantBeDeliveredAreLogged(t *testing.T) {
	logs := captureLogs(t)
	cluster := newCluster(t, "orders")
	client := cluster.app(func(cfg *kafka.Config) {
		cfg.Connections["default"].Producer.Options["message.timeout.ms"] = 300
	})
	if err := cluster.mock.SetBrokerDown(1); err != nil {
		t.Fatal(err)
	}

	if err := kafka.Publish("orders").WithBody("paid").Send(client.Context()); err != nil {
		t.Fatal(err)
	}
	_ = kafka.Flush(client.Context())

	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(logs.String(), `msg="Kafka could not deliver a message."`) {
		if time.Now().After(deadline) {
			t.Fatalf("got logs %q, want the undelivered message", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSyncMessagesThatCantBeDeliveredAreNotLoggedAgain(t *testing.T) {
	logs := captureLogs(t)
	cluster := newCluster(t, "orders")
	client := cluster.app(func(cfg *kafka.Config) {
		cfg.Connections["default"].Producer.Options["message.timeout.ms"] = 300
	})
	if err := cluster.mock.SetBrokerDown(1); err != nil {
		t.Fatal(err)
	}

	err := kafka.PublishSync("orders").WithBody("paid").Send(client.Context())

	if err == nil {
		t.Fatal("the message was delivered")
	}
	if got := logs.String(); strings.Contains(got, "Kafka could not deliver a message.") {
		t.Errorf("got logs %q, want the failure only returned", got)
	}
}

func TestFlushingWaitsForASlowDeliveryWithinOneAttempt(t *testing.T) {
	cluster := newCluster(t, "orders")
	client := cluster.app(func(cfg *kafka.Config) {
		conn := cfg.Connections["default"]
		conn.Producer.FlushRetries = 1
		conn.Producer.FlushTimeout = time.Second
		cfg.Connections["default"] = conn
	})
	ctx := client.Context()
	producer, err := kafka.Use("").Producer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Client().Close)

	if err := kafka.PublishSync("orders").WithBody(1).Send(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cluster.mock.SetRoundtripDuration(1, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := kafka.Publish("orders").WithBody(2).Send(ctx); err != nil {
		t.Fatal(err)
	}
	if err := kafka.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	if queued := producer.Client().Len(); queued != 0 {
		t.Errorf("flush returned with %d messages still queued", queued)
	}
}

func TestFlushingFailsWhenMessagesAreStillUndelivered(t *testing.T) {
	cluster := newCluster(t, "orders")
	client := cluster.app(func(cfg *kafka.Config) {
		conn := cfg.Connections["default"]
		conn.Producer.FlushRetries = 2
		conn.Producer.FlushTimeout = 50 * time.Millisecond
		cfg.Connections["default"] = conn
	})
	events := eventtest.New(client, eventtest.Only(kafka.PublishingFailed{}))
	if err := cluster.mock.SetBrokerDown(1); err != nil {
		t.Fatal(err)
	}

	if err := kafka.Publish("orders").WithBody("paid").Send(client.Context()); err != nil {
		t.Fatal(err)
	}
	err := kafka.Flush(client.Context())

	var undelivered *kafka.CouldNotPublishError
	if !errors.As(err, &undelivered) || undelivered.Undelivered != 1 || undelivered.Connection != "default" {
		t.Fatalf("got %v, want a CouldNotPublishError", err)
	}
	events.AssertDispatchedTimes[kafka.PublishingFailed](1)
}

func TestTheFlushTickDeliversQueuedMessages(t *testing.T) {
	cluster := newCluster(t, "orders")
	client := cluster.app(nil)

	if err := kafka.Publish("orders").WithBody(1).Send(client.Context()); err != nil {
		t.Fatal(err)
	}
	if err := client.Tick("kafka:flush"); err != nil {
		t.Fatal(err)
	}

	producer, err := kafka.Use("").Producer(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	if queued := producer.Client().Len(); queued != 0 {
		t.Errorf("%d messages are still queued", queued)
	}
}

func TestTheDeliveryReportCallbackReceivesEachReport(t *testing.T) {
	cluster := newCluster(t, "orders")
	var delivered atomic.Int32
	client := cluster.app(func(cfg *kafka.Config) {
		conn := cfg.Connections["default"]
		conn.OnDeliveryReport = func(_ context.Context, report kafka.DeliveryReport) {
			if report.Err == nil && report.Topic == "orders" {
				delivered.Add(1)
			}
		}
		cfg.Connections["default"] = conn
	})

	if err := kafka.PublishSync("orders").WithBody(1).Send(client.Context()); err != nil {
		t.Fatal(err)
	}

	if delivered.Load() != 1 {
		t.Errorf("the callback received %d reports, want 1", delivered.Load())
	}
}

func TestChangesApplyToTheGivenMessageWithoutModifyingIt(t *testing.T) {
	original := kafka.NewMessage().WithKey("original").WithHeader("a", "1")

	pending := kafka.Publish("orders").WithKey("changed").WithMessage(original).WithHeader("b", "2")
	message := pending.Message()

	if message.Key() != "changed" || message.Topic() != "orders" || message.ID() != original.ID() {
		t.Errorf("got key %q, topic %q and id %q", message.Key(), message.Topic(), message.ID())
	}
	if _, ok := message.Header("a"); !ok {
		t.Error("the header of the given message was lost")
	}
	if original.Key() != "original" || original.Topic() != "" {
		t.Errorf("the given message was modified: key %q, topic %q", original.Key(), original.Topic())
	}
	if _, ok := original.Header("b"); ok {
		t.Error("the header was added to the given message")
	}
}

func TestTheTopicOfTheMessageWinsOverTheOneGivenToPublish(t *testing.T) {
	message := kafka.Publish("orders").WithMessage(kafka.NewMessage().OnTopic("payments")).Message()

	if message.Topic() != "payments" {
		t.Errorf("got topic %q", message.Topic())
	}
}

func TestMessagesNeedATopic(t *testing.T) {
	client := newApp(t, nil)

	err := kafka.Publish("").WithBody(1).Send(client.Context())

	if err == nil || !strings.Contains(err.Error(), "without a topic") {
		t.Errorf("got %v", err)
	}
}

func TestConnectionsMustBeConfigured(t *testing.T) {
	client := newApp(t, nil)

	err := kafka.Use("missing").Publish("orders").Send(client.Context())

	if err == nil || !strings.Contains(err.Error(), `the connection "missing" is not configured`) {
		t.Errorf("got %v", err)
	}
}

func TestAnIDSetInTheHeaderIsTheMessageID(t *testing.T) {
	cluster := newCluster(t, "orders")
	client := cluster.app(nil)
	events := eventtest.New(client, eventtest.Only(kafka.MessageDelivered{}))

	err := kafka.PublishSync("orders").WithHeader("laravel-kafka::message-id", "operation-42").WithBody(1).Send(client.Context())
	if err != nil {
		t.Fatal(err)
	}

	events.AssertDispatched(func(e kafka.MessageDelivered) bool { return e.MessageID == "operation-42" })
	if got := header(cluster.read("orders", 1)[0], "laravel-kafka::message-id"); got != "operation-42" {
		t.Errorf("sent the id %q", got)
	}
}
