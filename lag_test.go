package kafka_test

import (
	"testing"

	"github.com/mateusjunges/laravel-kafka-go"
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
