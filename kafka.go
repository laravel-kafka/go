package kafka

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
)

// Kafka is the package that installs Kafka in an application, and the
// service that holds its connections. Create it with [New], list it in
// laravel.Options.Packages, and reach it from any context with [From].
type Kafka struct {
	configure []func(cfg *Config, env *config.Env)
	config    Config

	mu          sync.Mutex
	connections map[string]*connection

	// fake is the Kafka fake kafkatest installed, or nil.
	fake atomic.Pointer[fakeState]
}

// New returns the package. It reads its [Config] from the environment, and
// each configure function changes the settings afterwards, such as to list
// the application's consumers or add a connection. Like the Configure option
// of an application, it receives the environment to read settings of its own
// from:
//
//	kafka.New(func(cfg *kafka.Config, env *config.Env) {
//		cfg.Consumers = consumers.All
//		cfg.Connections["analytics"] = kafka.NewConnectionConfig(env.String("KAFKA_ANALYTICS_BROKERS", "localhost:9092"))
//	})
func New(configure ...func(cfg *Config, env *config.Env)) *Kafka {
	return &Kafka{configure: configure}
}

// Register installs the package in an application. Laravel calls it while
// the application starts, and it returns an error when the configuration is
// invalid, such as a connection without brokers, so the application refuses
// to start.
func (k *Kafka) Register(app *laravel.Registrar) error {
	cfg := configFromEnv(app.Env(), app.Config().App.Name)
	for _, change := range k.configure {
		change(&cfg, app.Env())
	}
	if err := errors.Join(cfg.validate(), validateConsumers(cfg.Consumers)); err != nil {
		return err
	}

	k.mu.Lock()
	k.config = cfg
	k.connections = map[string]*connection{}
	k.mu.Unlock()
	k.fake.Store(nil)

	app.Services(k)
	app.Ticks(laravel.Tick{
		Name:          "kafka:flush",
		Every:         time.Second,
		RunOnShutdown: true,
		Run:           Flush,
	})
	app.Commands(
		&consumeCommand{},
		&consumersCommand{},
		&restartConsumersCommand{},
		&makeConsumerCommand{},
	)

	return nil
}

// From returns the Kafka package installed in the application ctx carries.
// It panics when the application didn't list the package in
// laravel.Options.Packages.
func From(ctx context.Context) *Kafka {
	return laravel.ServicesOf[*Kafka](ctx)
}

// Config returns the package's configuration. Treat it as read-only.
func (k *Kafka) Config() *Config {
	return &k.config
}
