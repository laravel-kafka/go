---
title: Assert Published
weight: 2
---

When you want to assert that a message was published into kafka, you can make use of the `AssertPublished` method, with `kafkatest.Like` to compare it with the message you expect:

```go
func TestMyAwesomeApp(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client)

	pending := kafka.Publish("topic").
		WithHeaders(map[string]string{"key": "value"}).
		WithBody(map[string]any{"foo": "bar"})

	if err := pending.Send(client.Context()); err != nil {
		t.Fatal(err)
	}

	published.AssertPublished(kafkatest.Like(pending.Message()))
}
```

You can also use `AssertPublished` without passing any argument:

```go
func TestMyAwesomeApp(t *testing.T) {
	client := tests.New(t)
	published := kafkatest.New(t, client)

	err := kafka.Publish("topic").
		WithHeaders(map[string]string{"key": "value"}).
		WithBody(map[string]any{"foo": "bar"}).
		Send(client.Context())
	if err != nil {
		t.Fatal(err)
	}

	published.AssertPublished()
}
```

To check the published message yourself, pass a function receiving each published message and returning whether it matches:

```go
published.AssertPublished(func(m *kafka.Message) bool {
	return m.Body().(map[string]any)["foo"] == "bar"
})
```

When you pass several functions, such as `kafkatest.Like` and one of your own, a published message must match all of them.
