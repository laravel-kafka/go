// Package kafka produces and consumes Kafka messages in Laravel for Go
// applications, with the API of the Laravel Kafka PHP package v3. It talks to
// Kafka through librdkafka, using confluent-kafka-go.
//
// Install the package in bootstrap/app.go:
//
//	laravel.Options{
//		Packages: []laravel.Package{kafka.New()},
//	}
//
// Then publish messages from any code that has the application's context:
//
//	err := kafka.Publish("orders").
//		WithKey("42").
//		WithBody(map[string]any{"id": 42, "status": "paid"}).
//		Send(ctx)
package kafka
