package kafka

import (
	"context"
	"slices"
	"testing"
	"time"
)

type triedConsumer struct{ options ConsumerOptions }

func (c triedConsumer) ConsumerOptions() ConsumerOptions { return c.options }

func (triedConsumer) Handle(context.Context, *ConsumerMessage, *Consumer) error { return nil }

func TestTriesCountTheFirstAttempt(t *testing.T) {
	for tries, retries := range map[int]int{0: 0, 1: 0, 2: 1, 4: 3} {
		cfg := &consumerConfig{}
		for _, change := range ConsumerFor(triedConsumer{ConsumerOptions{Topics: []string{"orders"}, Tries: tries}}).changes {
			change(cfg)
		}

		if cfg.retries != retries || len(cfg.invalid) != 0 {
			t.Errorf("Tries %d retried %d times with %v, want %d retries", tries, cfg.retries, cfg.invalid, retries)
		}
	}
}

func TestTheBackoffOfDefinitionsFollowsQueuedJobs(t *testing.T) {
	cfg := &consumerConfig{}
	options := ConsumerOptions{Topics: []string{"orders"}, Tries: 5, Backoff: []time.Duration{time.Second, 5 * time.Second}}
	for _, change := range ConsumerFor(triedConsumer{options}).changes {
		change(cfg)
	}

	var waits []time.Duration
	for attempt := 1; attempt < options.Tries; attempt++ {
		waits = append(waits, cfg.backoffBefore(attempt))
	}

	if want := []time.Duration{time.Second, 5 * time.Second, 5 * time.Second, 5 * time.Second}; !slices.Equal(waits, want) {
		t.Errorf("waited %v, want %v", waits, want)
	}
}
