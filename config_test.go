package kafka_test

import (
	"strings"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"

	"go.laravelkafka.com"
)

func TestTheDefaultConnectionIsReadFromTheEnvironment(t *testing.T) {
	client := newApp(t, nil, laraveltest.Env(map[string]string{
		"APP_NAME":                       "My Shop",
		"KAFKA_BROKERS":                  "kafka-1:9092,kafka-2:9092",
		"KAFKA_SECURITY_PROTOCOL":        "SSL",
		"KAFKA_USERNAME":                 "user",
		"KAFKA_PASSWORD":                 "secret",
		"KAFKA_MECHANISM":                "SCRAM-SHA-512",
		"KAFKA_COMPRESSION_TYPE":         "lz4",
		"KAFKA_AUTO_COMMIT":              "false",
		"KAFKA_CONSUMER_DEFAULT_TIMEOUT": "500",
		"KAFKA_OFFSET_RESET":             "earliest",
		"KAFKA_MESSAGE_ID_KEY":           "message-id",
		"KAFKA_CACHE_STORE":              "database",
	}))

	cfg := kafka.From(client.Context()).Config()
	conn := cfg.Connections["default"]

	if cfg.Default != "default" || cfg.MessageIDKey != "message-id" || cfg.CacheStore != "database" {
		t.Errorf("got default %q, message id key %q and cache store %q", cfg.Default, cfg.MessageIDKey, cfg.CacheStore)
	}
	if conn.Brokers != "kafka-1:9092,kafka-2:9092" || conn.SecurityProtocol != "SSL" {
		t.Errorf("got brokers %q and protocol %q", conn.Brokers, conn.SecurityProtocol)
	}
	if conn.SASL == nil || *conn.SASL != (kafka.SASL{Mechanism: "SCRAM-SHA-512", Username: "user", Password: "secret"}) {
		t.Errorf("got SASL %+v", conn.SASL)
	}
	if conn.Producer.Options["compression.codec"] != "lz4" {
		t.Errorf("got producer options %v", conn.Producer.Options)
	}
	if conn.Consumer.GroupID != "my-shop" || conn.Consumer.AutoCommit || conn.Consumer.Timeout != 500*time.Millisecond {
		t.Errorf("got consumer config %+v", conn.Consumer)
	}
	if conn.Consumer.Options["auto.offset.reset"] != "earliest" {
		t.Errorf("got consumer options %v", conn.Consumer.Options)
	}
}

func TestTheDefaultsMatchThePHPPackage(t *testing.T) {
	client := newApp(t, nil)

	cfg := kafka.From(client.Context()).Config()
	conn := cfg.Connections["default"]

	if conn.Brokers != "localhost:9092" || conn.SecurityProtocol != "PLAINTEXT" || conn.SASL != nil {
		t.Errorf("got %+v", conn)
	}
	if !conn.Consumer.AutoCommit || conn.Consumer.Timeout != 2*time.Second || conn.Consumer.GroupID == "" {
		t.Errorf("got consumer config %+v", conn.Consumer)
	}
	if conn.Producer.FlushRetries != 10 || conn.Producer.FlushTimeout != time.Second || conn.Producer.TransactionTimeout != 30*time.Second || conn.Producer.Options["compression.codec"] != "snappy" {
		t.Errorf("got producer config %+v", conn.Producer)
	}
	if cfg.MessageIDKey != "laravel-kafka::message-id" || cfg.CacheStore != "" {
		t.Errorf("got message id key %q and cache store %q", cfg.MessageIDKey, cfg.CacheStore)
	}
}

func TestTheOldEnvironmentVariablesAreNotRead(t *testing.T) {
	client := newApp(t, nil, laraveltest.Env(map[string]string{
		"KAFKA_USERNAME":   "user",
		"KAFKA_MECHANISMS": "SCRAM-SHA-512",
		"MESSAGE_ID_KEY":   "message-id",
	}))

	cfg := kafka.From(client.Context()).Config()

	if mechanism := cfg.Connections["default"].SASL.Mechanism; mechanism != "PLAIN" {
		t.Errorf("got mechanism %q, want PLAIN", mechanism)
	}
	if cfg.MessageIDKey != "laravel-kafka::message-id" {
		t.Errorf("got message id key %q", cfg.MessageIDKey)
	}
}

func TestConnectionsCanBeAddedInCode(t *testing.T) {
	client := newApp(t, func(cfg *kafka.Config) {
		cfg.Connections["analytics"] = kafka.NewConnectionConfig("analytics:9092")
		cfg.Default = "analytics"
	})

	cfg := kafka.From(client.Context()).Config()

	if cfg.Default != "analytics" || cfg.Connections["analytics"].Brokers != "analytics:9092" {
		t.Errorf("got %+v", cfg)
	}
	if timeout := cfg.Connections["analytics"].Producer.TransactionTimeout; timeout != 30*time.Second {
		t.Errorf("got a transaction timeout of %s, want 30s", timeout)
	}
}

func TestAnInvalidConfigurationStopsTheApplication(t *testing.T) {
	tests := map[string]struct {
		configure func(cfg *kafka.Config)
		want      string
	}{
		"missing default": {
			configure: func(cfg *kafka.Config) { cfg.Default = "missing" },
			want:      `the default Kafka connection "missing" is not configured`,
		},
		"no brokers": {
			configure: func(cfg *kafka.Config) { cfg.Connections["analytics"] = kafka.NewConnectionConfig(" ") },
			want:      `the Kafka connection "analytics" has no brokers`,
		},
		"negative transaction timeout": {
			configure: func(cfg *kafka.Config) {
				conn := kafka.NewConnectionConfig("payments:9092")
				conn.Producer.TransactionTimeout = -time.Second
				cfg.Connections["payments"] = conn
			},
			want: `the transaction timeout of the Kafka connection "payments" is negative (-1s)`,
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := laravel.New(laravel.Options{
				Config:   laraveltest.Config(),
				Env:      config.NewEnv(nil),
				Packages: []laravel.Package{kafka.New(func(cfg *kafka.Config, _ *config.Env) { test.configure(cfg) })},
			})

			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got %v, want an error containing %q", err, test.want)
			}
		})
	}
}

func TestConnectionsCanReadTheEnvironment(t *testing.T) {
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{kafka.New(func(cfg *kafka.Config, env *config.Env) {
			cfg.Connections["analytics"] = kafka.NewConnectionConfig(env.String("KAFKA_ANALYTICS_BROKERS", "localhost:9092"))
		})},
	}, laraveltest.Env(map[string]string{"KAFKA_ANALYTICS_BROKERS": "analytics:9092"}))

	if got := kafka.From(client.Context()).Config().Connections["analytics"].Brokers; got != "analytics:9092" {
		t.Errorf("got brokers %q", got)
	}
}
