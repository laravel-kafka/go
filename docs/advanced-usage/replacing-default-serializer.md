---
title: Replacing the default serializer/deserializer
weight: 1
---

Out of the box, every connection publishes messages with the `kafka.JSONSerializer`, and consumes them with the `kafka.JSONDeserializer`. There is no service container to bind them in: the serializer and the deserializer belong to each [connection](/advanced-usage/connections), in the `Producer.Serializer` and `Consumer.Deserializer` fields of its configuration.

To replace them, set both fields in a function given to `kafka.New`, in `bootstrap/app.go`:

```go
kafka.New(func(cfg *kafka.Config, env *config.Env) {
	conn := cfg.Connections["default"]
	conn.Producer.Serializer = MyCustomSerializer{}
	conn.Consumer.Deserializer = MyCustomDeserializer{}
	cfg.Connections["default"] = conn
}),
```

To use a different serializer or deserializer for a single connection, for instance a cluster where messages are encoded with Avro, set them on that connection only:

```go
analytics := kafka.NewConnectionConfig("analytics-kafka:9092")
analytics.Producer.Serializer = avroSerializer
analytics.Consumer.Deserializer = avroDeserializer
cfg.Connections["analytics"] = analytics
```

The serializer and deserializer are values, so build them with their dependencies, such as a schema registry client, before giving them to the connection. A single message can still use another serializer with [`UsingSerializer`](/producing-messages/custom-serializers), and a single consumer another deserializer with [`UsingDeserializer`](/consuming-messages/custom-deserializers).
