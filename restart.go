package kafka

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/date"

	laravel "go.laravel.com"
)

// restartCacheKey is the cache key where kafka:restart-consumers stores when
// every consumer was asked to restart. The same keys as the PHP package.
const restartCacheKey = "laravel-kafka:consumer:restart"

// restartSignalLifetime is how long a restart signal is kept. The cache has no
// forever, so it is long enough to never expire while a consumer runs.
const restartSignalLifetime = 10 * 365 * 24 * time.Hour

// restartKey returns the cache key storing when either every consumer, for
// an empty name, or the consumers with the given name were asked to restart.
func restartKey(consumer string) string {
	if consumer == "" {
		return restartCacheKey
	}
	sum := sha1.Sum([]byte(consumer))

	return restartCacheKey + ":" + hex.EncodeToString(sum[:])
}

// RestartConsumers asks every running consumer, or the ones with the given
// names, to stop once they finish the message they handle, so a process
// manager starts them again with the new code. It stores the signal in the
// cache store named by [Config.CacheStore], or the application's default
// cache store, so use a store every server shares, such as database or redis.
func RestartConsumers(ctx context.Context, consumers ...string) error {
	store, _, err := restartCache(ctx)
	if err != nil {
		return err
	}
	now := date.Now(ctx).UnixNano()
	if len(consumers) == 0 {
		return store.Put(ctx, restartKey(""), now, restartSignalLifetime)
	}
	for _, consumer := range consumers {
		if err := store.Put(ctx, restartKey(consumer), now, restartSignalLifetime); err != nil {
			return err
		}
	}

	return nil
}

// restartCache returns the cache keeping the restart signals, and the name of
// its store: the store [Config.CacheStore] names, or the application's
// default store when it is empty. It returns an error when the application
// has no store with that name, or the store can't be opened.
func restartCache(ctx context.Context) (c *cache.Cache, name string, err error) {
	name = From(ctx).config.CacheStore
	if name == "" {
		return cache.From(ctx), config.From(ctx).Cache.Store, nil
	}
	defer func() {
		if r := recover(); r != nil {
			c, err = nil, fmt.Errorf("the Kafka cache store %q can't be used: %v; set KAFKA_CACHE_STORE to a configured cache store, or leave it unset for the default store", name, r)
		}
	}()

	return cache.Use(name).Resolve(ctx), name, nil
}

// lastRestart returns the last time every consumer, or the consumers named
// name, were asked to restart.
func lastRestart(ctx context.Context, name string) (int64, error) {
	store, _, err := restartCache(ctx)
	if err != nil {
		return 0, err
	}
	restarts, err := store.Many[int64](ctx, restartKey(""), restartKey(name))
	if err != nil {
		return 0, err
	}
	var last int64
	for _, restart := range restarts {
		last = max(last, restart)
	}

	return last, nil
}

// restartChecker returns a function the consumer calls after each message,
// which stops the consumer once it was asked to restart since it started. It
// reads the cache once every restart check interval.
func (c *Consumer) restartChecker(ctx context.Context) func(ctx context.Context) {
	started, err := lastRestart(ctx, c.config.name)
	warned := false
	if err != nil {
		slog.WarnContext(ctx, "Kafka consumers can't read the restart signal from the cache.", "consumer", c.config.name, "error", err)
		warned = true
	}
	next := time.Now().Add(c.config.restartCheck)

	return func(ctx context.Context) {
		if time.Now().Before(next) {
			return
		}
		next = time.Now().Add(c.config.restartCheck)

		last, err := lastRestart(ctx, c.config.name)
		switch {
		case err != nil:
			if !warned {
				slog.WarnContext(ctx, "Kafka consumers can't read the restart signal from the cache.", "consumer", c.config.name, "error", err)
				warned = true
			}
		case last != started:
			c.requestStop(StopRestart)
		}
	}
}

// restartConsumersCommand asks consumers to restart.
type restartConsumersCommand struct{}

func (*restartConsumersCommand) Name() string        { return "kafka:restart-consumers" }
func (*restartConsumersCommand) Description() string { return "Restart Kafka consumers" }

func (*restartConsumersCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{
		Name:        "CONSUMER",
		Description: "The consumers to restart; omit them to restart every consumer",
		Many:        true,
	}}
}

func (*restartConsumersCommand) Run(ctx context.Context, c *console.Console) error {
	store, name, err := restartCache(ctx)
	if err != nil {
		return err
	}
	switch store.Store().(type) {
	case cache.DiscardStore, *cache.DiscardStore:
		return fmt.Errorf("cache store `%s` keeps nothing, so no consumer would see this; set `KAFKA_CACHE_STORE` to a shared store, such as `database`", name)
	case *cache.MemoryStore:
		c.Warnf("Cache store `%s` only reaches this process. Set `KAFKA_CACHE_STORE` to a shared store, such as `database`.", name)
	}

	if err := RestartConsumers(ctx, c.Args...); err != nil {
		return err
	}
	if len(c.Args) == 0 {
		c.Success("Restart signal sent.")

		return nil
	}
	c.Successf("Restart signal sent to `%s`.", strings.Join(c.Args, "`, `"))

	return nil
}
