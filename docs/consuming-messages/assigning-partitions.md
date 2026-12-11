---
title: Assigning consumers to a topic partition
weight: 3
---

Kafka clients allow you to implement your own partition assignment strategies for consumers.

If you have a topic with multiple consumers and want to assign a consumer to a specific partition of a topic, you can use the `AssignPartitions` method of the consumer builder:

```go
var partition int32 = 1 // The partition number you want to assign

consumer := kafka.NewConsumer().
	AssignPartitions(kafka.Partition("your-topic-name", partition))
```

The `AssignPartitions` method accepts any number of `kafka.TopicPartition` values, which `kafka.Partition` builds. You can assign multiple partitions to the same consumer by passing more of them:

```go
consumer := kafka.NewConsumer().
	AssignPartitions(
		kafka.Partition("your-topic-name", 1),
		kafka.Partition("your-topic-name", 2),
		kafka.Partition("your-topic-name", 3),
	)
```

A consumer with assigned partitions doesn't join its consumer group, so the group doesn't share them with other consumers. Each partition is read from the offset its consumer group committed, see [consuming messages from specific offsets](/consuming-messages/consuming-from-specific-offsets) to choose another one.

## Dynamic Partition Discovery

If you don't know the partition numbers in advance (which is common when using consumer groups), you can use the partition discovery features:

```go
consumer := kafka.NewConsumer("your-topic-name").
	WithGroupID("your-group").
	OnPartitionsAssigned(func(ctx context.Context, partitions []kafka.TopicPartition, consumer *kafka.Consumer) {
		slog.InfoContext(ctx, "Partitions assigned.", "count", len(partitions))

		for _, partition := range partitions {
			slog.InfoContext(ctx, "Partition assigned.", "partition", partition.Partition)
		}
	}).
	WithHandlerFunc(handle)
```

For more advanced partition discovery and dynamic offset assignment, see the [Partition Discovery documentation](/consuming-messages/partition-discovery).
