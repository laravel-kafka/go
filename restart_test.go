package kafka_test

import (
	"context"
	"testing"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/eventtest"
	"go.laravel.com/laraveltest"

	"github.com/mateusjunges/laravel-kafka-go"
)

func memoryCache() laraveltest.Option {
	return laraveltest.Env(map[string]string{"CACHE_STORE": "memory"})
}

func TestTheRestartCommandStoresTheSignal(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil, memoryCache())

	client.Command("kafka:restart-consumers").AssertSuccessful().AssertErrorOutputContains("restart signal sent")
	client.Command("kafka:restart-consumers store-order").AssertSuccessful().AssertErrorOutputContains("sent to: store-order")

	for _, key := range []string{kafka.RestartCacheKey(""), kafka.RestartCacheKey("store-order")} {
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

func TestRestartKeysMatchThePHPPackage(t *testing.T) {
	if got := kafka.RestartCacheKey("store-order"); got != "laravel-kafka:consumer:restart:6bff2c58e3eb085c628b32874fe4cb7a29517c0a" {
		t.Errorf("got %s", got)
	}
	if got := kafka.RestartCacheKey(""); got != "laravel-kafka:consumer:restart" {
		t.Errorf("got %s", got)
	}
}
