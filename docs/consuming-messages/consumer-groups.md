---
title: Consumer groups
weight: 4
---

Kafka consumers belonging to the same consumer group share a group id. The consumers in a group divide the topic partitions as fairly amongst themselves as possible by establishing that each partition is only consumed by a single consumer from the group.

To attach your consumer to a consumer group, you can use the `WithGroupID` method to specify the consumer group id:

```go
consumer := kafka.NewConsumer().WithGroupID("foo")
```

When no group is given, consumers use the group of their [connection](/advanced-usage/connections), defined by its `Consumer.GroupID` setting. By default, it is named after your application, from the `APP_NAME` environment variable, so different applications consuming from the same cluster don't join the same group by accident.

### Kafka Consumer Group Rebalancing

Watch how Kafka automatically redistributes partitions among consumers when the consumer group changes. Add or remove consumers to see the rebalancing process in action.

<x-docs.animation.rebalance />

### Partition Assignment Strategies

You can configure how Kafka assigns partitions to consumers in your consumer group by specifying a rebalance strategy:

```go
consumer := kafka.NewConsumer().
	WithGroupID("my-group").
	WithRebalanceStrategy(kafka.RoundRobin)
```

#### Available Strategies

- **Range** (`kafka.Range`): Default strategy. Assigns partitions on a per topic basis by dividing partitions evenly among consumers.
- **Round Robin** (`kafka.RoundRobin`): Distributes partitions evenly across all consumers in a round robin fashion.
- **Cooperative Sticky** (`kafka.CooperativeSticky`): Maintains balanced assignments while preserving existing assignments during rebalancing, and rebalances cooperatively, moving only the partitions that change owner, for reduced downtime.

The PHP package also lists a plain sticky strategy, which librdkafka doesn't implement. Use `kafka.CooperativeSticky` instead.

#### Examples

```go
// Using Range strategy (default)
consumer := kafka.NewConsumer().
	WithGroupID("my-group").
	WithRebalanceStrategy(kafka.Range)

// Using Round Robin for better distribution
consumer = kafka.NewConsumer().
	WithGroupID("my-group").
	WithRebalanceStrategy(kafka.RoundRobin)

// Using Cooperative Sticky for minimal downtime
consumer = kafka.NewConsumer().
	WithGroupID("my-group").
	WithRebalanceStrategy(kafka.CooperativeSticky)
```

You can also set the strategy using raw options:

```go
consumer := kafka.NewConsumer().
	WithGroupID("my-group").
	WithOption("partition.assignment.strategy", "roundrobin")
```
