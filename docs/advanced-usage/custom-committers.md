---
title: Custom Committers
weight: 4
---

In auto commit mode, the consumer stores the offset of each message after it is processed, and librdkafka commits the stored offsets in the background. Committers are used when handlers commit offsets themselves, by calling the `Commit`, `CommitMessage` or `CommitOffsets` methods of the consumer, usually in [manual commit](/advanced-usage/manual-commit) mode.

The `kafka.Committer` interface has a single method:

```go
type Committer interface {
	Commit(ctx context.Context, offsets []kafka.TopicPartition) error
}
```

It receives the offsets to commit: none, to commit the offsets of the current assignment, as `Commit` asks, the offset right after a message, as `CommitMessage` asks, or the offsets given to `CommitOffsets`.

### Usage example

The following committer retries commits while the consumer group is rebalancing. It receives the confluent-kafka-go consumer, which it commits with:

```go
import (
	"context"
	"errors"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/mateusjunges/laravel-kafka-go"
)

type RetryingCommitter struct {
	client *ckafka.Consumer
}

func (r RetryingCommitter) Commit(ctx context.Context, offsets []kafka.TopicPartition) error {
	var err error
	for range 3 {
		if err = r.commit(offsets); !rebalancing(err) {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}

	return err
}

func (r RetryingCommitter) commit(offsets []kafka.TopicPartition) error {
	if len(offsets) == 0 {
		_, err := r.client.Commit()

		return err
	}

	partitions := make([]ckafka.TopicPartition, len(offsets))
	for i, offset := range offsets {
		partitions[i] = ckafka.TopicPartition{Topic: &offset.Topic, Partition: offset.Partition, Offset: ckafka.Offset(offset.Offset)}
	}
	_, err := r.client.CommitOffsets(partitions)

	return err
}

func rebalancing(err error) bool {
	var kafkaErr ckafka.Error

	return errors.As(err, &kafkaErr) && kafkaErr.Code() == ckafka.ErrRebalanceInProgress
}
```

To use it, pass the function that creates it from the confluent-kafka-go consumer to the `UsingCommitter` method of the consumer builder:

```go
consumer, err := kafka.NewConsumer("orders").
	WithManualCommit().
	UsingCommitter(func(client *ckafka.Consumer) kafka.Committer {
		return RetryingCommitter{client: client}
	}).
	WithHandler(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
		// ...

		return consumer.CommitMessage(ctx, message)
	}).
	Build(ctx)
```

The function runs each time the consumer starts consuming, with the consumer it creates.
