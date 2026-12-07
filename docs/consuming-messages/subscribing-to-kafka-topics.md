---
title: Subscribing to kafka topics
weight: 2
---

With a consumer created, you can subscribe to a kafka topic using the `Subscribe` method:

```go
consumer := kafka.NewConsumer().Subscribe("topic")
```

Of course, you can subscribe to more than one topic at once, either passing every topic to a single call or calling it once for each topic:

```go
consumer := kafka.NewConsumer().Subscribe("topic-1", "topic-2", "topic-n")

// Or, one by one:
consumer = kafka.NewConsumer().
	Subscribe("topic-1").
	Subscribe("topic-2")
```

A topic subscribed more than once is only consumed once.
