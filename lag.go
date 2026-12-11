package kafka

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// Lag returns how far behind a consumer group is on the given topics, read
// through the default connection, like [Connection.Lag]:
//
//	lags, err := kafka.Lag(ctx, "orders-group", "orders")
func Lag(ctx context.Context, groupID string, topics ...string) ([]PartitionLag, error) {
	return Use("").Lag(ctx, groupID, topics...)
}

// PartitionLag is how far behind a consumer group is on a partition.
type PartitionLag struct {
	Topic     string
	Partition int32
	// Committed is the offset the group committed, the next message it
	// reads, or -1 when it committed none.
	Committed int64
	// LowWatermark is the offset of the oldest message of the partition.
	LowWatermark int64
	// HighWatermark is the offset the next message published to the
	// partition gets.
	HighWatermark int64
	// Lag is how many messages the group has yet to read, or -1 when it
	// committed no offset.
	Lag int64
}

// Lag returns how far behind a consumer group is on the given topics, for
// each of their partitions, comparing the offsets the group committed with
// the high watermarks of the partitions. The group isn't joined, so its
// consumers aren't rebalanced. It waits up to ten seconds for Kafka, or until
// ctx ends. When the application is faked, it returns no lag without
// connecting to Kafka.
func (c *Connection) Lag(ctx context.Context, groupID string, topics ...string) ([]PartitionLag, error) {
	k := From(ctx)
	if k.fake.Load() != nil {
		return nil, nil
	}
	conn, err := k.connection(c.name)
	if err != nil {
		return nil, err
	}

	timeout := 10 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = min(timeout, time.Until(deadline))
	}
	ms := int(timeout.Milliseconds())

	cfg := &consumerConfig{
		conn:             conn.config,
		brokers:          conn.config.Brokers,
		groupID:          groupID,
		securityProtocol: conn.config.SecurityProtocol,
		sasl:             conn.config.SASL,
		options:          mergeOptions(conn.config.Options, conn.config.Consumer.Options),
	}
	configMap := cfg.configMap()
	client, err := ckafka.NewConsumer(&configMap)
	if err != nil {
		return nil, fmt.Errorf("kafka: creating a consumer to read the lag of %s: %w", groupID, err)
	}
	defer client.Close()

	var partitions []ckafka.TopicPartition
	for _, topic := range topics {
		metadata, err := client.GetMetadata(&topic, false, ms)
		if err != nil {
			return nil, fmt.Errorf("kafka: reading the partitions of %s: %w", topic, err)
		}
		for _, partition := range metadata.Topics[topic].Partitions {
			partitions = append(partitions, ckafka.TopicPartition{Topic: &topic, Partition: partition.ID})
		}
	}
	if len(partitions) == 0 {
		return nil, nil
	}

	committed, err := client.Committed(partitions, ms)
	if err != nil {
		return nil, fmt.Errorf("kafka: reading the offsets %s committed: %w", groupID, err)
	}

	lags := make([]PartitionLag, 0, len(committed))
	for _, partition := range committed {
		topic := topicOf(partition)
		low, high, err := client.QueryWatermarkOffsets(topic, partition.Partition, ms)
		if err != nil {
			return nil, fmt.Errorf("kafka: reading the watermarks of %s [%d]: %w", topic, partition.Partition, err)
		}
		lag := PartitionLag{Topic: topic, Partition: partition.Partition, Committed: -1, LowWatermark: low, HighWatermark: high, Lag: -1}
		// Partitions without a committed offset have a negative one.
		if offset := int64(partition.Offset); offset >= 0 {
			lag.Committed = offset
			lag.Lag = max(0, high-offset)
		}
		lags = append(lags, lag)
	}
	slices.SortFunc(lags, func(a, b PartitionLag) int {
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})

	return lags, nil
}
