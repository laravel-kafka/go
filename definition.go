package kafka

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"go.laravel.com/str"
)

// Definition is a consumer an application lists in [Config.Consumers], which
// kafka:consume runs by name. It is the Go counterpart of the consumer
// classes of the PHP package: a type with a Handle method, and a
// ConsumerOptions method returning its settings:
//
//	type StoreOrder struct{}
//
//	func (StoreOrder) ConsumerOptions() kafka.ConsumerOptions {
//		return kafka.ConsumerOptions{
//			Topics:  []string{"orders"},
//			Group:   "orders",
//			Tries:   3,
//			Backoff: []time.Duration{time.Second, 5 * time.Second},
//			DLQ:     "orders-dlq",
//		}
//	}
//
//	func (StoreOrder) Handle(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
//		order, err := kafka.BodyAs[Order](message)
//		if err != nil {
//			return err
//		}
//
//		return model.Create(ctx, &order)
//	}
//
// A definition may also have a Failed method, notified when a message is
// handled as failed, a ShouldSkipFailedMessage method, deciding which failed
// messages are skipped when there is no dead letter queue, and a Configure
// method, which receives the consumer builder for everything ConsumerOptions
// doesn't cover. See [Failer], [Skipper] and [Configurer].
type Definition interface {
	Handler
	ConsumerOptions() ConsumerOptions
}

// ConsumerOptions are the settings of a [Definition].
type ConsumerOptions struct {
	// Name identifies the consumer in kafka:consume, in events, and when
	// restarting it. It is the kebab case name of the definition's type
	// unless set, such as store-order for StoreOrder.
	Name string
	// Topics are the topics to consume.
	Topics []string
	// Connection is the connection to consume from, or the default one.
	Connection string
	// Group is the consumer group, or the connection's.
	Group string
	// Tries is how many times a message may be handled before it is handled
	// as failed, including the first attempt, like the Tries of a queued job.
	// Zero means 1 attempt, which doesn't retry failed messages, and a
	// negative value makes Build fail. The last attempt is the one where the
	// Attempts of the message equal Tries.
	Tries int
	// Backoff is how long to wait before each retry, like the Backoff of a
	// queued job: each retry uses the next entry, and the last one repeats
	// for the remaining retries. An empty slice retries right away.
	Backoff []time.Duration
	// DLQ is the topic failed messages are sent to, once their tries are
	// used. Empty means no dead letter queue, and a topic made of spaces
	// makes Build fail. To name it after the first topic followed by "-dlq",
	// call WithDLQ on the builder from a Configure method instead.
	DLQ string
	// Middleware are the middleware the messages go through.
	Middleware []Middleware
}

// Failer is implemented by definitions notified when a message is handled as
// failed, once its retries are used, before it is sent to the dead letter
// queue, skipped, or stops the consumer. It can't change what happens to the
// message, so the error it returns is reported, as for a queued job's Failed
// method.
type Failer interface {
	Failed(ctx context.Context, message *ConsumerMessage, err error) error
}

// Skipper is implemented by definitions that skip some failed messages when
// there is no dead letter queue, instead of stopping the consumer. It is
// asked once per failed message, after its retries are used, with the error
// of the last attempt, and isn't asked when the message is sent to a dead
// letter queue. Return true to skip every failed message.
type Skipper interface {
	ShouldSkipFailedMessage(err error) bool
}

// Configurer is implemented by definitions that change their consumer
// builder, for anything ConsumerOptions doesn't cover, such as manual commits
// or librdkafka options.
type Configurer interface {
	Configure(builder *ConsumerBuilder)
}

// ConsumerFor returns the builder of a definition, with its options applied,
// so code of your own can run it:
//
//	consumer, err := kafka.ConsumerFor(consumers.StoreOrder{}).StopAfterMessages(10).Build(ctx)
func ConsumerFor(definition Definition) *ConsumerBuilder {
	options := definition.ConsumerOptions()

	builder := Use(options.Connection).
		Consumer(options.Topics...).
		WithName(definitionName(definition)).
		UsingHandler(definition).
		RetryFailedMessages(max(options.Tries, 1)-1, options.Backoff...).
		WithMiddleware(options.Middleware...)
	if options.Tries < 0 {
		builder.change(func(cfg *consumerConfig) {
			cfg.invalid = append(cfg.invalid, fmt.Errorf("kafka: the Tries of the consumer %q is %d: a consumer must try each message at least once", definitionName(definition), options.Tries))
		})
	}
	if options.Group != "" {
		builder.WithGroupID(options.Group)
	}
	if options.DLQ != "" {
		builder.WithDLQTopic(options.DLQ)
	}
	if skipper, ok := definition.(Skipper); ok {
		builder.SkipFailedMessagesWhen(skipper.ShouldSkipFailedMessage)
	}
	if failer, ok := definition.(Failer); ok {
		builder.OnMessageFailed(failer.Failed)
	}
	if configurer, ok := definition.(Configurer); ok {
		configurer.Configure(builder)
	}

	return builder
}

// definitionName returns the name of a definition.
func definitionName(definition Definition) string {
	if name := definition.ConsumerOptions().Name; name != "" {
		return name
	}
	t := reflect.TypeOf(definition)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}

	return str.Kebab(t.Name())
}

// definition returns the consumer definition with the given name.
func (k *Kafka) definition(name string) (Definition, bool) {
	for _, definition := range k.config.Consumers {
		if definitionName(definition) == name {
			return definition, true
		}
	}

	return nil, false
}

// validateConsumers reports definitions sharing a name, or without one.
func validateConsumers(definitions []Definition) error {
	var errs []error
	seen := map[string]bool{}
	for _, definition := range definitions {
		if definition == nil {
			errs = append(errs, errors.New("a Kafka consumer in Config.Consumers is nil"))

			continue
		}
		name := definitionName(definition)
		switch {
		case name == "":
			errs = append(errs, fmt.Errorf("the Kafka consumer %T has no name: set ConsumerOptions.Name", definition))
		case seen[name]:
			errs = append(errs, fmt.Errorf("two Kafka consumers are named %q: give one of them another ConsumerOptions.Name", name))
		}
		seen[name] = true
	}

	return errors.Join(errs...)
}
