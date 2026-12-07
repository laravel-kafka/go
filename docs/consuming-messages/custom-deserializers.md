---
title: Custom deserializers
weight: 7
---

To create a custom deserializer, you need to create a type that implements the `kafka.Deserializer` interface. This interface requires a `Deserialize` method, which receives the consumed message, with its raw `Payload`, and returns its body. A message that can't be deserialized fails without reaching the handler.

```go
type CSVDeserializer struct{}

func (CSVDeserializer) Deserialize(ctx context.Context, message *kafka.ConsumerMessage) (any, error) {
	return csv.NewReader(bytes.NewReader(message.Payload)).ReadAll()
}
```

To set the deserializer you want to use, use the `UsingDeserializer` method:

```go
consumer := kafka.NewConsumer("reports").UsingDeserializer(CSVDeserializer{})
```

The package ships `kafka.JSONDeserializer`, used by default, which decodes JSON objects into a `map[string]any`, and `kafka.RawDeserializer`, which gives handlers the payload as a string. To change the deserializer of every consumer of a connection, see [replacing the default serializer](/advanced-usage/replacing-default-serializer).

<x-docs.tip title="Hot tip!">
    The deserializer must use the same algorithm as the serializer used to produce this message.
</x-docs.tip>

### Using AVRO deserializer

The Avro deserializer of the PHP package isn't part of this package yet. The [schema registry packages](https://pkg.go.dev/github.com/confluentinc/confluent-kafka-go/v2/schemaregistry) of confluent-kafka-go can back a deserializer of your own, which reads the topic of each message from `message.Topic`:

```go
type AvroDeserializer struct {
	Deserializer *avrov2.Deserializer
}

func (d AvroDeserializer) Deserialize(ctx context.Context, message *kafka.ConsumerMessage) (any, error) {
	var body map[string]any
	err := d.Deserializer.DeserializeInto(message.Topic, message.Payload, &body)

	return body, err
}
```
