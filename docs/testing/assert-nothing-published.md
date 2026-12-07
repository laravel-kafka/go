---
title: Assert nothing published
weight: 4
---

You can assert that nothing was published at all, using the `AssertNothingPublished` method:

```go
func TestNothingIsPublishedForInvalidOrders(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client)

	client.Post("/orders", url.Values{"product": {""}})

	published.AssertNothingPublished()
}
```
