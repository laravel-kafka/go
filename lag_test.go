package kafka_test

import (
	"context"
	"testing"
	"time"

	"go.laravelkafka.com"
	"go.laravelkafka.com/kafkatest"
)

func TestLagComparesCommittedOffsetsWithHighWatermarks(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1", "2", "3")...)
	client := cluster.app(nil)

	consume(t, client.Context(), kafka.NewConsumer("orders").WithGroupID("orders").StopAfterMessages(1))

	lags, err := kafka.Use("").Lag(client.Context(), "orders", "orders")
	if err != nil {
		t.Fatal(err)
	}
	want := kafka.PartitionLag{Topic: "orders", Partition: 0, Committed: 1, LowWatermark: 0, HighWatermark: 3, Lag: 2}
	if len(lags) != 1 || lags[0] != want {
		t.Errorf("got %+v, want %+v", lags, want)
	}

	lags, err = kafka.Use("").Lag(client.Context(), "nobody", "orders")
	if err != nil || len(lags) != 1 || lags[0].Committed != -1 || lags[0].Lag != -1 {
		t.Errorf("got %+v, %v for a group without offsets", lags, err)
	}
}

func TestLagReadsTheDefaultConnection(t *testing.T) {
	t.Parallel()
	cluster := newCluster(t, "orders")
	cluster.produce("orders", values("1", "2")...)
	client := cluster.app(nil)

	lags, err := kafka.Lag(client.Context(), "nobody", "orders")
	want := kafka.PartitionLag{Topic: "orders", Partition: 0, Committed: -1, LowWatermark: 0, HighWatermark: 2, Lag: -1}
	if err != nil || len(lags) != 1 || lags[0] != want {
		t.Errorf("got %+v, %v, want %+v", lags, err, want)
	}
}

func TestFakedConnectionsReportNoLag(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil)
	kafkatest.New(t, client)
	ctx, cancel := context.WithTimeout(client.Context(), time.Second)
	defer cancel()

	for name, lag := range map[string]func() ([]kafka.PartitionLag, error){
		"kafka.Lag":           func() ([]kafka.PartitionLag, error) { return kafka.Lag(ctx, "orders", "orders") },
		"kafka.Use(\"\").Lag": func() ([]kafka.PartitionLag, error) { return kafka.Use("").Lag(ctx, "orders", "orders") },
		"an unconfigured connection": func() ([]kafka.PartitionLag, error) {
			return kafka.Use("analytics").Lag(ctx, "orders", "orders")
		},
	} {
		if lags, err := lag(); err != nil || lags != nil {
			t.Errorf("%s: got %+v, %v, want no lag", name, lags, err)
		}
	}
}
