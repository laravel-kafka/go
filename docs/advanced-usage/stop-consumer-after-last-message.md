---
title: Stop consumer when there are no messages left
weight: 6
---

Stopping consumers after the last received message is useful if you want to consume all messages from a given topic and stop your consumer when the last message arrives.

You can do it by adding a call to the `StopWhenEmpty` method when creating your consumer. [Consumer classes](/consuming-messages/class-structure) can use the `--stop-when-empty` option of the `kafka:consume` command instead.

```go
consumer, err := kafka.NewConsumer("topic").
	WithGroupID("group").
	StopWhenEmpty().
	UsingHandler(Handler{}).
	Build(ctx)
if err != nil {
	return err
}

return consumer.Consume(ctx)
```

When consuming a topic with multiple partitions, the consumer stops only after all assigned partitions have been fully read. Reaching the end of a single partition does not stop the consumer while other partitions still have messages to be processed.

The consumer sets the `enable.partition.eof` option for you, so it detects the end of a partition as soon as it is reached. When no message arrives within the consumer timeout, it also compares the position it reached in each assigned partition with the partition's high watermark, and stops once every partition was read to its end, so a slow fetch doesn't stop it early.

Until partitions are assigned to it, a consumer never considers itself empty, because joining a consumer group may take longer than the consumer timeout. This means a consumer that never gets a partition assigned (for example, when the group has more consumers than the topic has partitions) keeps waiting for one. If that can happen in your setup, use `StopAfter` (or the `--max-time` option of the `kafka:consume` command) to limit how long the consumer runs.
