package kafka_test

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.laravelkafka.com"
)

// BenchmarkPublish measures sequential sends, including the final flush for
// asynchronous publishing. Mixed runs send every hundredth message
// synchronously. Set KAFKA_BENCHMARK_BROKERS to use a test broker instead
// of the mock cluster.
func BenchmarkPublish(b *testing.B) {
	const topic = "laravel-kafka-benchmark"
	const other = "laravel-kafka-benchmark-sync"
	brokers := os.Getenv("KAFKA_BENCHMARK_BROKERS")
	if brokers == "" {
		brokers = newCluster(b, topic, other).brokers()
	}

	for _, test := range []struct {
		name      string
		publish   func(string) *kafka.PendingMessage
		linger    string
		flushEach bool
		syncTopic string
		afterSync bool
	}{
		{name: "sync/default", publish: kafka.PublishSync},
		{name: "sync/linger=5", publish: kafka.PublishSync, linger: "5"},
		{name: "sync/linger=0", publish: kafka.PublishSync, linger: "0"},
		{name: "async/default", publish: kafka.Publish},
		{name: "async/after-sync", publish: kafka.Publish, afterSync: true},
		{name: "async/linger=0", publish: kafka.Publish, linger: "0"},
		{name: "mixed/same-topic", publish: kafka.Publish, syncTopic: topic},
		{name: "mixed/separate-topics", publish: kafka.Publish, syncTopic: other},
		{name: "flush-each", publish: kafka.Publish, flushEach: true},
	} {
		b.Run(test.name, func(b *testing.B) {
			var reports atomic.Int64
			want := int64(b.N) + 1 // Include the warmup message.
			if test.syncTopic != "" {
				want++ // Warm both clients.
			}
			warm := make(chan struct{})
			done := make(chan struct{})
			client := newApp(b, func(cfg *kafka.Config) {
				conn := cfg.Connections[cfg.Default]
				conn.Brokers = brokers
				if test.linger != "" {
					conn.Producer.Options["linger.ms"] = test.linger
				}
				conn.OnDeliveryReport = func(_ context.Context, report kafka.DeliveryReport) {
					if report.Err != nil {
						b.Error(report.Err)
					}
					if test.afterSync && report.MessageID == "in-flight" {
						return
					}
					switch reports.Add(1) {
					case 1:
						close(warm)
					case want:
						close(done)
					}
				}
				cfg.Connections[cfg.Default] = conn
			})
			ctx := client.Context()
			producer, err := kafka.Use("").Producer(ctx)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { producer.Client().Close() })

			// Establish the connection and fetch topic metadata before timing.
			if err := test.publish(topic).WithBody("warmup").Send(ctx); err != nil {
				b.Fatal(err)
			}
			if err := kafka.Flush(ctx); err != nil {
				b.Fatal(err)
			}
			select {
			case <-warm:
			case <-time.After(10 * time.Second):
				b.Fatal("missing warmup report")
			}
			if test.syncTopic != "" {
				if err := kafka.PublishSync(test.syncTopic).WithBody("warmup").Send(ctx); err != nil {
					b.Fatal(err)
				}
			}
			payload := strings.Repeat("x", 256)
			if test.afterSync {
				// Start the burst while an earlier synchronous send is in flight.
				// Its report is outside the measured batch.
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				err := kafka.PublishSync(topic).WithMessage(kafka.NewMessage().WithID("in-flight")).Send(canceled)
				if err != nil && !errors.Is(err, context.Canceled) {
					b.Fatal(err)
				}
			}
			b.ResetTimer()
			for i := range b.N {
				key := strconv.Itoa(i)
				body := map[string]any{"id": i, "name": "order-" + key, "payload": payload}
				publish, target := test.publish, topic
				if test.syncTopic != "" && i%100 == 99 {
					publish, target = kafka.PublishSync, test.syncTopic
				}
				if err := publish(target).WithKey(key).WithBody(body).Send(ctx); err != nil {
					b.Fatal(err)
				}
				if test.flushEach {
					if err := kafka.Flush(ctx); err != nil {
						b.Fatal(err)
					}
				}
			}
			if err := kafka.Flush(ctx); err != nil {
				b.Fatal(err)
			}
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				b.Fatalf("received %d delivery reports, want %d", reports.Load(), want)
			}
			b.StopTimer()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "messages/s")
		})
	}
}
