---
title: Consumer classes
weight: 10
---

Go has no classes, but consumers can be defined as types, the counterpart of the consumer classes of the PHP package, and run by the `kafka:consume` command. To create one, use the `make:kafka-consumer` command, which writes the consumer to the `consumers` directory, and adds it to the `All` list of `consumers/consumers.go`:

```shell
laravel make:kafka-consumer StoreOrder
```

A consumer type implements the `kafka.Definition` interface. Its `ConsumerOptions` method configures the consumer, and its `Handle` method receives each consumed message:

```go
package consumers

import (
	"context"
	"time"

	"go.laravelkafka.com"
	"go.laravel.com/model"

	"app/models"
)

type StoreOrder struct{}

func (StoreOrder) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{
		Topics:  []string{"orders"},
		Group:   "orders",
		Tries:   3,
		Backoff: []time.Duration{time.Second},
		DLQ:     "orders-dlq",
	}
}

func (StoreOrder) Handle(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
	order, err := kafka.BodyAs[models.Order](message)
	if err != nil {
		return err
	}

	return model.Create(ctx, &order)
}
```

The handler's context carries your application, so your queries, configuration and services work in it, and your consumer may hold any value it needs in its fields.

Register your consumers by giving the `All` list to the package, in `bootstrap/app.go`:

```go
Packages: []laravel.Package{
	kafka.New(func(cfg *kafka.Config, env *config.Env) {
		cfg.Consumers = consumers.All
	}),
},
```

### Available options

Only `Topics` and `Handle` are required. The other fields have defaults:

| Field | Description |
| --- | --- |
| `Topics` | The topics to consume. |
| `Connection` | The [connection](/advanced-usage/connections) to consume from. Defaults to `""`, which uses the default connection. |
| `Group` | The consumer group. Defaults to `""`, which uses the group of the connection. |
| `Tries` | How many times a message may be handled before it is handled as failed, including the first attempt, like the `Tries` of a queued job. Defaults to `0`, which means a single attempt, like `1`, so failed messages are not retried. A negative value makes the consumer fail to build. See [handling failed messages](/consuming-messages/handling-failed-messages). |
| `Backoff` | How long to wait before each retry, like the `Backoff` of a queued job, such as `[]time.Duration{time.Second, 5 * time.Second, 10 * time.Second}`. Each retry uses the next one, and the last one is used for the remaining retries. Defaults to no wait. Unlike a job, which is released back to the queue, the consumer waits and consumes nothing else meanwhile, so keep the total wait [below the poll interval](/consuming-messages/handling-failed-messages#retrying-failed-messages). |
| `DLQ` | The topic failed messages are sent to, after all their tries fail. Defaults to `""`, which disables the dead letter queue. A topic made only of spaces makes the consumer fail to build. To name it after the first topic followed by `-dlq`, call `builder.WithDLQ()` from a `Configure` method instead. |
| `Middleware` | The [middleware](/advanced-usage/middlewares) each message goes through before reaching `Handle`. |
| `Name` | The name of the consumer, see [naming consumers](#naming-consumers). |

To be notified when a message is handled as failed, add a `Failed` method. See [handling failed messages](/consuming-messages/handling-failed-messages#being-notified-of-failed-messages).

Failed messages stop the consumer when there is no dead letter queue. To skip some of them instead, add a `ShouldSkipFailedMessage(err error) bool` method. It receives the error that made the message fail, so only some failures can be skipped. See [skipping failed messages](/consuming-messages/handling-failed-messages#skipping-failed-messages).

### Naming consumers

Every consumer has a name, which identifies it in `kafka:consume`, in [events](/advanced-usage/events) and when [restarting consumers](/advanced-usage/running-consumers-in-production#restarting-consumers-after-deployments). Consumer types are named after their type in kebab case by default, so `StoreOrder` is named `store-order`. To use another name, set the `Name` field:

```go
func (StoreOrder) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{
		Name:   "orders",
		Topics: []string{"orders"},
	}
}
```

Two consumers with the same name stop the application from starting. When building a consumer yourself, use the `WithName` method of the consumer builder. Consumers without a name are named after the topics they consume, separated by commas:

```go
consumer := kafka.NewConsumer("orders").
	WithName("orders").
	UsingHandler(OrderHandler{})
```

The consumer passed to handlers, callbacks and events exposes its name, along with its connection, group and topics, through the `Name`, `ConnectionName`, `GroupID` and `Topics` methods.

### Middlewares

The `Middleware` field holds the [middleware](/advanced-usage/middlewares) each message goes through before reaching the `Handle` method:

```go
func (StoreOrder) ConsumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{
		Topics: []string{"orders"},
		Middleware: []kafka.Middleware{
			LogMessages,
			func(ctx context.Context, message *kafka.ConsumerMessage, next kafka.Next) error {
				return next(ctx, message)
			},
		},
	}
}
```

### Configuring the consumer builder

For any option not covered by `ConsumerOptions`, add a `Configure` method. It receives the consumer builder, with every method described in these docs:

```go
func (StoreOrder) Configure(builder *kafka.ConsumerBuilder) {
	builder.
		WithOption("max.poll.interval.ms", 600000).
		UsingDeserializer(kafka.RawDeserializer{})
}
```

### Running the consumer

Use the `kafka:consume` command, passing the consumer's name. `kafka:consumers` lists every consumer, with its topics, connection and group:

```shell
laravel kafka:consume store-order
laravel kafka:consumers
```

The command prints a line for each message it handles, like `queue:work` prints each job, and accepts the following options:

| Option | Description |
| --- | --- |
| `--max-messages` | Stop after handling the given number of messages. |
| `--max-time` | Stop after the given number of seconds. |
| `--stop-when-empty` | Stop once there are no messages left in the assigned partitions. |

`--max-messages` and `--max-time` must be a whole number of at least 1. Any other value makes the command fail with an error naming the option and the value given, before the consumer starts.

You can also build the consumer yourself, for instance to run it from your own command, with the `kafka.ConsumerFor` function:

```go
consumer, err := kafka.ConsumerFor(consumers.StoreOrder{}).Build(ctx)
if err != nil {
	return err
}

return consumer.Consume(ctx)
```

To keep the consumer process running permanently in the background, use a process monitor such as Supervisor. See [running consumers in production](/advanced-usage/running-consumers-in-production) for how to configure it, and how to restart consumers after deployments.
