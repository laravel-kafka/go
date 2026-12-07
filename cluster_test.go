package kafka_test

import (
	"testing"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.laravel.com/laraveltest"

	"github.com/mateusjunges/laravel-kafka-go"
)

// cluster is a Kafka cluster running in the test's process, librdkafka's mock
// cluster.
type cluster struct {
	t    testing.TB
	mock *ckafka.MockCluster
}

// newCluster starts a mock cluster with the given topics, each with a single
// partition, and stops it when the test ends.
func newCluster(t testing.TB, topics ...string) *cluster {
	t.Helper()

	mock, err := ckafka.NewMockCluster(1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mock.Close)

	c := &cluster{t: t, mock: mock}
	for _, topic := range topics {
		c.createTopic(topic, 1)
	}

	return c
}

func (c *cluster) createTopic(topic string, partitions int) {
	c.t.Helper()

	if err := c.mock.CreateTopic(topic, partitions, 1); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) brokers() string {
	return c.mock.BootstrapServers()
}

// app builds an application whose default connection points to the cluster.
func (c *cluster) app(configure func(cfg *kafka.Config), with ...laraveltest.Option) *laraveltest.Client {
	c.t.Helper()

	return newApp(c.t, func(cfg *kafka.Config) {
		conn := cfg.Connections["default"]
		conn.Brokers = c.brokers()
		conn.Producer.Options = map[string]any{}
		// The mock cluster waits for the session to time out before letting a
		// new member join a group that another member left.
		conn.Consumer.Options = map[string]any{
			"auto.offset.reset":     "earliest",
			"session.timeout.ms":    3000,
			"heartbeat.interval.ms": 500,
		}
		conn.Consumer.Timeout = 100 * time.Millisecond
		cfg.Connections["default"] = conn
		if configure != nil {
			configure(cfg)
		}
	}, with...)
}

// read reads count messages from the start of topic.
func (c *cluster) read(topic string, count int) []*ckafka.Message {
	c.t.Helper()

	consumer, err := ckafka.NewConsumer(&ckafka.ConfigMap{
		"bootstrap.servers":  c.brokers(),
		"group.id":           "reader-" + topic,
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": false,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	defer consumer.Close()

	if err := consumer.Subscribe(topic, nil); err != nil {
		c.t.Fatal(err)
	}

	var messages []*ckafka.Message
	deadline := time.Now().Add(10 * time.Second)
	for len(messages) < count && time.Now().Before(deadline) {
		message, err := consumer.ReadMessage(100 * time.Millisecond)
		if err == nil {
			messages = append(messages, message)
		}
	}
	if len(messages) < count {
		c.t.Fatalf("read %d messages from %s, want %d", len(messages), topic, count)
	}

	return messages
}

// produce publishes raw messages to topic, for consumers to read.
func (c *cluster) produce(topic string, messages ...*ckafka.Message) {
	c.t.Helper()

	producer, err := ckafka.NewProducer(&ckafka.ConfigMap{"bootstrap.servers": c.brokers(), "go.delivery.reports": false})
	if err != nil {
		c.t.Fatal(err)
	}
	defer producer.Close()

	for _, message := range messages {
		message.TopicPartition = ckafka.TopicPartition{Topic: &topic, Partition: ckafka.PartitionAny}
		if err := producer.Produce(message, nil); err != nil {
			c.t.Fatal(err)
		}
	}
	if remaining := producer.Flush(10_000); remaining > 0 {
		c.t.Fatalf("%d messages were not delivered to %s", remaining, topic)
	}
}

func header(message *ckafka.Message, name string) string {
	for _, h := range message.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}

	return ""
}
