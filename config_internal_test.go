package kafka

import (
	"maps"
	"testing"
	"time"
)

func TestSASLKeepsTheEncryptionOfTheSecurityProtocol(t *testing.T) {
	tests := map[string]string{
		"":               "SASL_PLAINTEXT",
		"PLAINTEXT":      "SASL_PLAINTEXT",
		"SASL_PLAINTEXT": "SASL_PLAINTEXT",
		"ssl":            "SASL_SSL",
		"SASL_SSL":       "SASL_SSL",
	}

	for protocol, want := range tests {
		conn := NewConnectionConfig("kafka:9092")
		conn.SecurityProtocol = protocol
		conn.SASL = &SASL{Mechanism: "PLAIN", Username: "user", Password: "secret"}

		if got := conn.securityProtocol(); got != want {
			t.Errorf("securityProtocol() with %q = %q, want %q", protocol, got, want)
		}
	}
}

func TestProducerOptionsLeaveOutConsumerOptions(t *testing.T) {
	conn := NewConnectionConfig("kafka:9092")
	conn.SecurityProtocol = "SSL"
	conn.Options = map[string]any{"debug": "all", "auto.offset.reset": "earliest", "sasl.username": "ignored"}
	conn.Producer.Options = map[string]any{"compression.codec": "lz4"}
	conn.SASL = &SASL{Mechanism: "PLAIN", Username: "user", Password: "secret"}

	want := map[string]any{
		"bootstrap.servers": "kafka:9092",
		"security.protocol": "SASL_SSL",
		"debug":             "all",
		"compression.codec": "lz4",
		"sasl.mechanisms":   "PLAIN",
		"sasl.username":     "user",
		"sasl.password":     "secret",
	}
	if got := conn.producerOptions(); !maps.Equal(got, want) {
		t.Errorf("producerOptions() = %v, want %v", got, want)
	}
}

func TestOptionValuesAreFormattedForLibrdkafka(t *testing.T) {
	tests := map[any]string{
		true:                    "true",
		false:                   "false",
		5:                       "5",
		"snappy":                "snappy",
		1500 * time.Millisecond: "1500",
	}

	for value, want := range tests {
		if got := optionString(value); got != want {
			t.Errorf("optionString(%v) = %q, want %q", value, got, want)
		}
	}
}

func TestConnectionsWithATransactionalIDAreTransactional(t *testing.T) {
	tests := map[string]struct {
		options, producer map[string]any
		want              bool
	}{
		"no id":                   {nil, nil, false},
		"producer option":         {nil, map[string]any{"transactional.id": "payments"}, true},
		"connection option":       {map[string]any{"transactional.id": "payments"}, nil, true},
		"nil id":                  {nil, map[string]any{"transactional.id": nil}, false},
		"empty id":                {nil, map[string]any{"transactional.id": ""}, false},
		"empty producer override": {map[string]any{"transactional.id": "payments"}, map[string]any{"transactional.id": ""}, false},
	}

	for name, test := range tests {
		conn := NewConnectionConfig("kafka:9092")
		conn.Options = test.options
		conn.Producer.Options = test.producer

		if got := conn.Transactional(); got != test.want {
			t.Errorf("%s: Transactional() = %v, want %v", name, got, test.want)
		}
		if _, ok := conn.producerOptions()["transactional.id"]; ok != test.want {
			t.Errorf("%s: the producer options have a transactional.id: %v, want %v", name, ok, test.want)
		}
	}
}
