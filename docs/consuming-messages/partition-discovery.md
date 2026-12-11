---
title: Partition Discovery and Dynamic Assignment
weight: 4
---

Laravel Kafka provides several methods to discover and work with partition assignments dynamically, which is especially useful when you need to set specific offsets but don't know the partition numbers in advance.

## Getting Assigned Partitions

While consuming, you can retrieve the current partition assignment from the consumer, which is passed to handlers and to the `BeforeConsuming` and `AfterConsuming` callbacks:

```go
consumer, err := kafka.NewConsumer("my-topic").
	WithGroupID("my-group").
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		for _, partition := range consumer.AssignedPartitions() {
			slog.DebugContext(ctx, "Assigned partition.", "topic", partition.Topic, "partition", partition.Partition)
		}

		return nil
	}).
	Build(ctx)
if err != nil {
	return err
}

return consumer.Consume(ctx)
```

**Note:** `AssignedPartitions()` returns no partitions before the consumer starts consuming, until the broker assigns partitions to it, and after it stops consuming. To react to assignments when they happen, use the callbacks described below.

## Partition Assignment Callbacks

You can set a callback that gets executed whenever partitions are assigned to your consumer:

```go
consumer := kafka.NewConsumer("my-topic").
	WithGroupID("my-group").
	OnPartitionsAssigned(func(ctx context.Context, partitions []kafka.TopicPartition, consumer *kafka.Consumer) {
		slog.InfoContext(ctx, "Partitions assigned.", "count", len(partitions))

		for _, partition := range partitions {
			slog.InfoContext(ctx, "Partition assigned.", "topic", partition.Topic, "partition", partition.Partition)
		}
	}).
	WithHandlerFunc(handle)
```

This callback is particularly useful for:

- Logging partition assignments for debugging
- Initializing partition specific resources
- Tracking partition assignment changes during rebalancing

To run code when partitions are taken away from your consumer, use the `OnPartitionsRevoked` method. Its callback runs before the partitions are removed from the assignment, so a consumer using [manual commits](/advanced-usage/manual-commit) can still commit the offsets of the messages it processed. Both callbacks receive the consumer as their last argument:

```go
consumer := kafka.NewConsumer("my-topic").
	WithGroupID("my-group").
	WithAutoCommit(false).
	OnPartitionsRevoked(func(ctx context.Context, partitions []kafka.TopicPartition, consumer *kafka.Consumer) {
		if err := consumer.Commit(ctx); err != nil {
			laravel.Report(ctx, err)
		}
	}).
	WithHandlerFunc(handle)
```

Every assignment and revocation also dispatches the `PartitionsAssigned` and `PartitionsRevoked` [events](/advanced-usage/events).

## Dynamic Partition Assignment with Offsets

The most powerful feature is the ability to dynamically assign offsets based on discovered partitions:

```go
consumer := kafka.NewConsumer("my-topic").
	WithGroupID("my-group").
	ResolveOffsetsUsing(func(ctx context.Context, partitions []kafka.TopicPartition) ([]kafka.TopicPartition, error) {
		for i, partition := range partitions {
			switch partition.Partition {
			case 0:
				// Start from the beginning for partition 0
				partitions[i].Offset = kafka.OffsetBeginning
			case 1:
				// Start from the end for partition 1
				partitions[i].Offset = kafka.OffsetEnd
			default:
				// Start from a specific offset for other partitions
				partitions[i].Offset = 1000
			}
		}

		return partitions, nil
	}).
	WithHandlerFunc(handle)
```

## Practical Examples

### Resume from Stored Offsets

```go
consumer := kafka.NewConsumer("user-events").
	WithGroupID("analytics-group").
	ResolveOffsetsUsing(func(ctx context.Context, partitions []kafka.TopicPartition) ([]kafka.TopicPartition, error) {
		for i, partition := range partitions {
			// Get the stored offset from the cache
			key := fmt.Sprintf("kafka_offset_%s_%d", partition.Topic, partition.Partition)
			stored, _, err := cache.Get[int64](ctx, key)
			if err != nil {
				return nil, err
			}

			partitions[i].Offset = stored
			slog.InfoContext(ctx, "Resuming from a stored offset.", "offset", stored, "partition", partition.Partition)
		}

		return partitions, nil
	}).
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		// Handle the message...

		// Store the current offset
		key := fmt.Sprintf("kafka_offset_%s_%d", message.Topic, message.Partition)

		return cache.Put(ctx, key, message.Offset+1, 24*time.Hour)
	})
```

### Partition-Specific Processing

```go
consumer := kafka.NewConsumer("orders").
	WithGroupID("order-processor").
	OnPartitionsAssigned(func(ctx context.Context, partitions []kafka.TopicPartition, consumer *kafka.Consumer) {
		// Initialize partition specific resources
		for _, partition := range partitions {
			// Each partition might handle a different region
			regions.Initialize(partition.Partition)

			slog.InfoContext(ctx, "Initialized the processor of a region.", "partition", partition.Partition)
		}
	}).
	WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		return regions.Process(ctx, message, message.Partition)
	})
```

## Manual Assignment

When you know the partitions to consume in advance, assign them with the `AssignPartitions` method instead. Each partition can have its own starting offset:

```go
consumer := kafka.NewConsumer("my-topic").
	WithGroupID("my-group").
	AssignPartitions(
		kafka.Partition("my-topic", 0).At(100),             // Start from offset 100
		kafka.Partition("my-topic", 1).At(kafka.OffsetEnd), // Start from the end
	).
	WithHandlerFunc(handle)
```

## Important Notes

1. **Timing**: Partition assignments happen during consumer group rebalancing, which occurs when consumers join or leave the group.

2. **Consumer Groups**: If you're using consumer groups, partition assignments are managed by Kafka's partition assignment strategy. Manual assignments override consumer group behavior.

3. **Rebalancing**: When using `OnPartitionsAssigned()`, `OnPartitionsRevoked()` or `ResolveOffsetsUsing()`, your callbacks will be called every time a rebalance occurs. They can be used together, in any order: the partitions are assigned with the offsets returned by `ResolveOffsetsUsing()`, and then passed to the `OnPartitionsAssigned()` callback. They rely on the default partition assignment, which `OnRebalance()` replaces, so they can't be combined with it, and `Build` returns an error when they are. With the cooperative sticky [rebalance strategy](/consuming-messages/consumer-groups#partition-assignment-strategies), partitions are added to and removed from the assignment one rebalance at a time, so the callbacks receive only the partitions that were just assigned.

4. **Error Handling**: Report the errors of your callbacks with `laravel.Report`, since they run while the consumer group rebalances, and a panic in them disrupts the rebalancing process.

5. **Performance**: Partition assignment callbacks should be fast, as they block the rebalancing process.

This partition discovery functionality solves the common problem of needing to know partition numbers before consumption starts, making it much easier to implement features like offset management, partition aware processing, and resumable consumers.
