package kafka_test

import (
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/laraveltest"

	"github.com/mateusjunges/laravel-kafka-go"
)

// newApp builds an application with the package installed, changing its
// configuration with configure.
func newApp(t testing.TB, configure func(cfg *kafka.Config), with ...laraveltest.Option) *laraveltest.Client {
	t.Helper()

	var changes []func(cfg *kafka.Config)
	if configure != nil {
		changes = append(changes, configure)
	}

	return laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{kafka.New(changes...)},
	}, with...)
}
