---
title: Custom serializers
weight: 4
---

Serialization is the process of converting messages to bytes, and deserialization is the inverse process, converting bytes back into data your application can use. Producers use serializers to prepare messages for transmission, and consumers use deserializers to read them.

This package provides two serializers and deserializers out of the box:

- `kafka.JSONSerializer` and `kafka.JSONDeserializer`, used by default.
- `kafka.RawSerializer` and `kafka.RawDeserializer`, which publish `[]byte` and `string` bodies as they are, and give handlers the payload as a `string`.

To create a custom serializer, create a type that implements the `kafka.Serializer` interface, which requires a `Serialize` method receiving the context and the message, and returning the bytes to publish:

```go
package serializers

import (
	"context"
	"encoding/xml"

	"github.com/mateusjunges/laravel-kafka-go"
)

type XMLSerializer struct{}

func (XMLSerializer) Serialize(_ context.Context, message *kafka.Message) ([]byte, error) {
	return xml.Marshal(message.Body())
}
```

Then tell the producer to use it with the `UsingSerializer` method:

```go
err := kafka.Publish("topic").
	UsingSerializer(serializers.XMLSerializer{}).
	WithBody(invoice).
	Send(ctx)
```

To change the serializer used by default, for every message of a connection, see [replacing the default serializer](/advanced-usage/replacing-default-serializer).

### Using the AVRO serializer

The PHP package ships an Avro serializer backed by a schema registry. This package doesn't include one yet. confluent-kafka-go's [schemaregistry](https://pkg.go.dev/github.com/confluentinc/confluent-kafka-go/v2/schemaregistry) packages can back a `kafka.Serializer` of your own, which serializes the body of each message with the schema registered for its topic:

```go
package serializers

import (
	"context"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/avrov2"

	"github.com/mateusjunges/laravel-kafka-go"
)

type AvroSerializer struct {
	Serializer *avrov2.Serializer
}

func (s AvroSerializer) Serialize(_ context.Context, message *kafka.Message) ([]byte, error) {
	return s.Serializer.Serialize(message.Topic(), message.Body())
}
```

Create the `avrov2.Serializer` with `avrov2.NewSerializer`, from a schema registry client, and use it as the [default serializer](/advanced-usage/replacing-default-serializer) of the connection whose messages are encoded with Avro. See [migrating from the PHP package](/migrating-from-the-php-package) for the other differences.
