// Package kafka produces and consumes Kafka messages in Laravel for Go
// applications, with the API of the Laravel Kafka PHP package v3. It talks to
// Kafka through librdkafka, using confluent-kafka-go.
//
// Install the package in bootstrap/app.go, listing the application's
// consumers:
//
//	laravel.Options{
//		Packages: []laravel.Package{
//			kafka.New(func(cfg *kafka.Config, env *config.Env) {
//				cfg.Consumers = consumers.All
//			}),
//		},
//	}
//
// Publish messages from any code that has the application's context, such as
// a handler's request or a job's ctx:
//
//	err := kafka.Publish("orders").
//		WithKey("42").
//		WithBody(map[string]any{"id": 42, "status": "paid"}).
//		Send(ctx)
//
// A consumer is a [Definition]: a type with a ConsumerOptions method and a
// Handle method, which kafka:consume runs by name:
//
//	type StoreOrder struct{}
//
//	func (StoreOrder) ConsumerOptions() kafka.ConsumerOptions {
//		return kafka.ConsumerOptions{Topics: []string{"orders"}, DLQ: "orders-dlq"}
//	}
//
//	func (StoreOrder) Handle(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
//		return orders.Store(ctx, message.Body)
//	}
//
// Tests fake Kafka with the kafkatest package.
package kafka
