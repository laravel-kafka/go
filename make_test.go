package kafka_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.laravel.com/laraveltest"
)

func TestMakeConsumerWritesAConsumerAndListsIt(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	client := newApp(t, nil, laraveltest.Env(map[string]string{"APP_BASE_PATH": base}))

	client.Command("make:kafka-consumer store-order").
		AssertSuccessful().
		AssertErrorOutputContains("Consumer created at `consumers/store_order.go`.").
		AssertErrorOutputContains("cfg.Consumers = consumers.All")
	client.Command("make:kafka-consumer SendReceipt").AssertSuccessful()

	consumer := read(t, filepath.Join(base, "consumers", "store_order.go"))
	for _, want := range []string{"type StoreOrder struct{}", "func (StoreOrder) ConsumerOptions() kafka.ConsumerOptions", "func (StoreOrder) Handle(ctx context.Context"} {
		if !strings.Contains(consumer, want) {
			t.Errorf("the consumer doesn't contain %q:\n%s", want, consumer)
		}
	}
	list := read(t, filepath.Join(base, "consumers", "consumers.go"))
	if !strings.Contains(list, "StoreOrder{},\n\tSendReceipt{},") {
		t.Errorf("the consumers aren't listed:\n%s", list)
	}
}

func TestMakeConsumerRefusesToReplaceAConsumer(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil, laraveltest.Env(map[string]string{"APP_BASE_PATH": t.TempDir()}))

	client.Command("make:kafka-consumer StoreOrder").AssertSuccessful()
	client.Command("make:kafka-consumer store-order").AssertFailed().AssertErrorOutputContains("a consumer already exists in `consumers/store_order.go`")
}

func TestMakeConsumerRejectsInvalidNames(t *testing.T) {
	t.Parallel()
	client := newApp(t, nil, laraveltest.Env(map[string]string{"APP_BASE_PATH": t.TempDir()}))

	client.Command("make:kafka-consumer 1orders").AssertFailed().AssertErrorOutputContains("needs to start with a letter")
	client.CommandArgs([]string{"make:kafka-consumer", "orders:store"}).AssertFailed()
}

func read(t *testing.T, path string) string {
	t.Helper()

	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	return string(contents)
}
