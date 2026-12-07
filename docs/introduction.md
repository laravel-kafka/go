---
title: Introduction
weight: 1
---

Do you use Kafka in your Laravel for Go applications? Most Kafka clients give you a lot of power, but very little help: you end up writing the same producer setup, consumer loop, retry logic and dead letter queue handling over and over again, and testing all of that is painful.

Laravel Kafka for Go is a port of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) PHP package, and follows its v3 API. It brings the same fluent API for producing and consuming Kafka messages to [Laravel for Go](https://laravel.com/go) applications, built on top of [confluent-kafka-go](https://github.com/confluentinc/confluent-kafka-go), and it follows the conventions of the framework: the package reads named connections from your application's environment, consumers are types you list in a `consumers` package like your commands and jobs, every function takes the application's context, and the `kafka:consume`, `kafka:consumers`, `kafka:restart-consumers` and `make:kafka-consumer` commands run from your application's binary.

Publish a message from a handler, a job or a command:

```go
err := kafka.Publish("orders").
	WithKey("42").
	WithBody(map[string]any{"id": 42, "status": "paid"}).
	Send(r)
```

`Send` queues the message on the producer of the default connection, which delivers it in the background, and the package flushes the queued messages for you at the right moments (see [producing messages](/producing-messages/producing-messages)).

Then write the consumer that handles it:

```go
package consumers

import (
	"context"

	"github.com/mateusjunges/laravel-kafka-go"
)

type StoreOrder struct{}

func (StoreOrder) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{
		Topics: []string{"orders"},
		Group:  "orders",
		DLQ:    true,
	}
}

func (StoreOrder) Handle(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
	order, err := kafka.BodyAs[Order](message)
	if err != nil {
		return err
	}

	return orders.Store(ctx, order)
}
```

And run it by its name:

```shell
laravel kafka:consume store-order
```

If you already know the PHP package, most of what you know applies here. Method names are the same, written in Go's style (`withKey` becomes `WithKey`), and the `default` connection reads the same environment variables. The [migrating from the PHP package](/migrating-from-the-php-package) page lists the differences.

## We have badges!

<section class="article_badges">
    <a href="https://pkg.go.dev/github.com/mateusjunges/laravel-kafka-go"><img src="https://pkg.go.dev/badge/github.com/mateusjunges/laravel-kafka-go.svg" alt="Go reference"></a>
    <a href="https://github.com/mateusjunges/laravel-kafka-go/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-brightgreen.svg?style=flat" alt="License"></a>
    <a href="https://github.com/mateusjunges/laravel-kafka-go/actions/workflows/tests.yml"><img src="https://github.com/mateusjunges/laravel-kafka-go/actions/workflows/tests.yml/badge.svg" alt="Continuous integration"></a>
</section>
