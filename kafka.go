package kafka

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	laravel "go.laravel.com"
)

// Kafka is the package that installs Kafka in an application. Create it with
// [New] and list it in laravel.Options.Packages.
type Kafka struct {
	configure []func(cfg *Config)
}

// New returns the package. It reads its [Config] from the environment, and
// each configure function changes the settings afterwards, such as to add a
// connection:
//
//	kafka.New(func(cfg *kafka.Config) {
//		cfg.Connections["analytics"] = kafka.NewConnectionConfig("analytics-kafka:9092")
//	})
func New(configure ...func(cfg *Config)) *Kafka {
	return &Kafka{configure: configure}
}

// Register installs the package in an application. It is called by Laravel
// while the application starts, and returns an error when the configuration
// is invalid, such as a connection without brokers.
func (k *Kafka) Register(app *laravel.Registrar) error {
	cfg := configFromEnv(app.Env(), app.Config().App.Name)
	for _, change := range k.configure {
		change(&cfg)
	}
	if err := errors.Join(cfg.validate(), validateConsumers(cfg.Consumers)); err != nil {
		return err
	}

	app.Services(newManager(cfg))
	app.Ticks(laravel.Tick{
		Name:          "kafka:flush",
		Every:         time.Second,
		RunOnShutdown: true,
		Run:           Flush,
	})
	app.Commands(&consumeCommand{}, &consumersCommand{}, &restartConsumersCommand{})

	return nil
}

// manager holds the state the package keeps for one application: its
// configuration and its connections. Each application has one, registered as
// a service, so tests running in parallel never share producers or fakes.
type manager struct {
	config Config

	mu          sync.Mutex
	connections map[string]*connection

	// fake is the Kafka fake kafkatest installed, or nil.
	fake atomic.Pointer[fakeState]
}

func newManager(cfg Config) *manager {
	return &manager{config: cfg, connections: map[string]*connection{}}
}

// from returns the manager of the application ctx carries. It panics when the
// application didn't install the package.
func from(ctx context.Context) *manager {
	return laravel.ServicesOf[*manager](ctx)
}

// Settings returns the package's configuration in the application ctx
// carries. Treat it as read-only.
func Settings(ctx context.Context) *Config {
	return &from(ctx).config
}
