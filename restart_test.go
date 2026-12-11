package kafka_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/eventtest"
	"go.laravel.com/laraveltest"

	"go.laravelkafka.com"
)

func memoryCache() laraveltest.Option {
	return laraveltest.Env(map[string]string{"CACHE_STORE": "memory"})
}

func TestTheRestartCommandStoresTheSignal(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil, memoryCache())

	client.Command("kafka:restart-consumers").
		AssertSuccessful().
		AssertErrorOutputContains("Restart signal sent.").
		AssertErrorOutputContains("Cache store `memory` only reaches this process.")
	client.Command("kafka:restart-consumers store-order payments").AssertSuccessful().AssertErrorOutputContains("Restart signal sent to `store-order`, `payments`.")

	// The keys of the PHP package, so either restarts the consumers of both.
	for _, key := range []string{"laravel-kafka:consumer:restart", "laravel-kafka:consumer:restart:6bff2c58e3eb085c628b32874fe4cb7a29517c0a"} {
		if _, ok, err := cache.Get[int64](client.Context(), key); !ok || err != nil {
			t.Errorf("the key %s isn't stored: %v", key, err)
		}
	}
}

func TestConsumersStopWhenAskedToRestart(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	client := cluster.app(nil, memoryCache())
	events := eventtest.New(client, eventtest.Only(kafka.ConsumerStopped{}))
	ctx, cancel := context.WithTimeout(client.Context(), 30*time.Second)
	defer cancel()

	restarted := false
	consume(t, ctx, kafka.NewConsumer("orders").
		WithName("orders").
		AfterConsuming(func(ctx context.Context, _ *kafka.Consumer) {
			if !restarted {
				restarted = true
				if err := kafka.RestartConsumers(ctx, "orders"); err != nil {
					t.Error(err)
				}
			}
		}))

	events.AssertDispatched(func(e kafka.ConsumerStopped) bool { return e.Reason == kafka.StopRestart })
}

func TestTheRestartSignalNeedsACacheThatKeepsIt(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil, laraveltest.Env(map[string]string{"CACHE_STORE": "discard"}))

	client.Command("kafka:restart-consumers").AssertFailed().AssertErrorOutputContains("keeps nothing, so no consumer would see this")
}

func TestTheRestartSignalUsesTheKafkaCacheStore(t *testing.T) {
	t.Parallel()
	client := newApp(t, func(cfg *kafka.Config) {
		cfg.CacheStore = "discard"
	}, memoryCache())

	client.Command("kafka:restart-consumers").AssertFailed().AssertErrorOutputContains("cache store `discard` keeps nothing")
}

func TestTheRestartSignalIsStoredInTheKafkaCacheStore(t *testing.T) {
	t.Parallel()
	client := newApp(t, func(cfg *kafka.Config) {
		cfg.CacheStore = "memory"
	}, laraveltest.Env(map[string]string{"CACHE_STORE": "discard"}))

	client.Command("kafka:restart-consumers").AssertSuccessful().AssertErrorOutputContains("Cache store `memory` only reaches this process.")

	if _, ok, err := cache.Use("memory").Get[int64](client.Context(), "laravel-kafka:consumer:restart"); !ok || err != nil {
		t.Errorf("the restart signal isn't in the memory store: %v", err)
	}
}

func TestAnUnknownKafkaCacheStoreFailsTheRestartCommand(t *testing.T) {
	t.Parallel()
	client := newApp(t, func(cfg *kafka.Config) {
		cfg.CacheStore = "nowhere"
	}, memoryCache())

	client.Command("kafka:restart-consumers").AssertFailed().AssertErrorOutputContains(`the Kafka cache store "nowhere" can't be used`)
	if err := kafka.RestartConsumers(client.Context()); err == nil || !strings.Contains(err.Error(), "KAFKA_CACHE_STORE") {
		t.Errorf("got %v", err)
	}
}
