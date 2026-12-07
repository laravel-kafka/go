---
title: Sending multiple messages with the same producer
weight: 9
---

Every connection has a single producer, created the first time you publish a message and shared by every message published through that connection afterwards. You don't need to do anything to reuse it:

```go
for _, order := range orders {
	err := kafka.Publish("orders").
		WithKey(strconv.FormatInt(order.ID, 10)).
		WithBody(order).
		Send(ctx)
	if err != nil {
		return err
	}
}
```

The messages are delivered in the background, and flushed every second while your server, queue workers and consumers run (see [producing messages](/producing-messages/producing-messages)). If you need to wait until all of them are delivered before moving on, call `kafka.Flush(ctx)`.

The producer is safe for concurrent use, so goroutines and concurrent requests may publish through it at the same time.
