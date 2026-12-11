---
title: Consuming messages from specific offsets
weight: 3
---

Kafka clients allow you to implement your own partition assignment strategies for consumers, and you can also consume messages from specific offsets.

If you have a topic with multiple consumers and want to assign a consumer to a specific partition offset, you can use the `AssignPartitions` method of the consumer builder, giving each partition the offset to start from with `At`:

```go
var partition int32 = 1 // The partition number you want to assign.
var offset int64 = 0    // The offset you want to start consuming messages from.

consumer := kafka.NewConsumer().
	AssignPartitions(kafka.Partition("your-topic-name", partition).At(offset))
```

Besides a number, the offset can be one of the logical offsets of librdkafka: `kafka.OffsetBeginning`, the first message still available in the partition, `kafka.OffsetEnd`, the next message published to it, or `kafka.OffsetStored`, the offset the consumer group committed. A partition built with `kafka.Partition` starts from `kafka.OffsetStored` unless you call `At`.

## Dynamic Offset Assignment

If you need to assign offsets dynamically based on partition assignments (useful when you don't know partition numbers in advance), you can use the `ResolveOffsetsUsing` method:

```go
consumer := kafka.NewConsumer("your-topic-name").
	WithGroupID("your-group").
	ResolveOffsetsUsing(func(ctx context.Context, partitions []kafka.TopicPartition) ([]kafka.TopicPartition, error) {
		for i, partition := range partitions {
			// Set different offsets based on partition or other logic
			if partition.Partition == 0 {
				partitions[i].Offset = 0 // Start from beginning
			} else {
				partitions[i].Offset = kafka.OffsetEnd // Start from end
			}
		}

		return partitions, nil
	}).
	WithHandlerFunc(handle)
```

When the function returns an error, the error is reported and the partitions are assigned with the offsets they had.

For more information about partition discovery and advanced offset management, see the [Partition Discovery documentation](/consuming-messages/partition-discovery).
