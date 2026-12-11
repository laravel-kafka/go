---
title: Using regex to subscribe to kafka topics
weight: 2
---

Kafka allows you to subscribe to topics using regex, and regex pattern matching is automatically performed for topics prefixed with `^` (e.g. `^myPfx[0-9]_.*`).

The consumer will see the new topics on its next periodic metadata refresh, which is controlled by the `topic.metadata.refresh.interval.ms` option.

To subscribe to topics using regex, you can simply pass the regex you want to use to the `Subscribe` method:

```go
consumer := kafka.NewConsumer().
	Subscribe("^myPfx_.*").
	WithHandlerFunc(handle)
```

This pattern will match any topics that start with `myPfx_`.
