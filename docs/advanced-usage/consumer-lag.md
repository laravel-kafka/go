---
title: Consumer lag
weight: 11
---

The lag of a consumer group is the number of messages published to its topics that it has not consumed yet. A lag that keeps growing means its consumers can't keep up, or are not running. Use `kafka.Lag` to get the lag of a consumer group on each partition of the given topics, read through the default connection:

```go
lags, err := kafka.Lag(ctx, "orders-group", "orders")
if err != nil {
	return err
}

for _, partition := range lags {
	slog.InfoContext(ctx, "Kafka consumer lag.", "topic", partition.Topic, "partition", partition.Partition, "lag", partition.Lag)
}
```

To read it through another [connection](/advanced-usage/connections), use the `Lag` method of that connection, such as `kafka.Use("analytics").Lag(ctx, "orders-group", "orders")`.

It returns a list of `kafka.PartitionLag`, sorted by topic and partition, with the following fields:

| Field | Description |
| --- | --- |
| `Topic` | The topic. |
| `Partition` | The partition. |
| `Committed` | The offset of the next message the group consumes from the partition, or `-1` when the group never committed an offset for it. |
| `LowWatermark` | The offset of the oldest message still available in the partition. |
| `HighWatermark` | The offset the next message published to the partition gets. |
| `Lag` | How many messages the group has not consumed yet, or `-1` when it never committed an offset for the partition. Where such a group starts reading depends on its `auto.offset.reset` option. |

The lag is read from the offsets the group committed, so it does not count the messages processed since the last commit. With auto commit, offsets are committed every `auto.commit.interval.ms`, 5 seconds by default.

The method does not join the consumer group, so it doesn't trigger a rebalance, and it works whether the consumers of the group are running or not. It queries the brokers for each partition, waiting up to 10 seconds for each request, or less when `ctx` has an earlier deadline. Running it from a [scheduled task](https://laravel.com/go/docs/scheduling) lets you keep track of the lag over time, and alert when it grows. With the [Kafka fake](/testing/fake) installed, it returns no partitions without connecting to Kafka.

While consuming, each consumer can also report the lag of its own partitions through the `StatisticsReported` [event](/advanced-usage/events), once the `statistics.interval.ms` option is set.
