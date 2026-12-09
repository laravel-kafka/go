package kafka_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mateusjunges/laravel-kafka-go"
)

// syncBuffer is a buffer logs can be written to from several goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// captureLogs sends the default logger's records to a buffer until the test
// ends. Tests using it can't run in parallel, since the default logger is
// shared.
func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()

	logs := &syncBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	return logs
}

func TestErrorsAreLoggedWithoutAnErrorCallback(t *testing.T) {
	logs := captureLogs(t)
	client := newApp(t, nil)

	consume(t, client.Context(), kafka.NewConsumer("unreachable").
		WithBrokers("127.0.0.1:1").
		StopAfter(time.Second))

	if got := logs.String(); !strings.Contains(got, `msg="Kafka reported an error."`) || !strings.Contains(got, "consumer=unreachable") {
		t.Errorf("got logs %q, want the error of the unreachable broker", got)
	}
}

func TestErrorCallbacksReplaceTheLog(t *testing.T) {
	logs := captureLogs(t)
	client := newApp(t, nil)
	var mu sync.Mutex
	var reported []error

	consume(t, client.Context(), kafka.NewConsumer("unreachable-with-callback").
		WithBrokers("127.0.0.1:1").
		OnError(func(_ context.Context, err error) {
			mu.Lock()
			defer mu.Unlock()
			reported = append(reported, err)
		}).
		StopAfter(time.Second))

	mu.Lock()
	defer mu.Unlock()
	if len(reported) == 0 {
		t.Error("the callback received no error")
	}
	if strings.Contains(logs.String(), "consumer=unreachable-with-callback") {
		t.Errorf("got logs %q, want the callback to receive the errors instead", logs.String())
	}
}
