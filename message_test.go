package kafka_test

import (
	"context"
	"testing"

	"github.com/mateusjunges/laravel-kafka-go"
)

func TestMessagesKeepTheirIDWhenTheirHeadersAreReplaced(t *testing.T) {
	message := kafka.NewMessage().WithHeader("a", "1")
	id := message.ID()

	message.WithHeaders(map[string]string{"b": "2"})

	if message.ID() != id || id == "" {
		t.Errorf("got id %q, want %q", message.ID(), id)
	}
	if _, ok := message.Header("a"); ok {
		t.Error("the replaced header is still there")
	}
	if value, _ := message.Header("b"); value != "2" {
		t.Errorf("got header b %q", value)
	}
}

func TestMessagesArePublishedToAnyPartitionByDefault(t *testing.T) {
	if got := kafka.NewMessage().Partition(); got != kafka.PartitionAny {
		t.Errorf("got partition %d", got)
	}
}

func TestBodyAsDecodesJSONPayloads(t *testing.T) {
	type order struct {
		ID     int64  `json:"id"`
		Status string `json:"status"`
	}
	message := &kafka.ConsumerMessage{Payload: []byte(`{"id":9007199254740993,"status":"paid"}`)}

	got, err := kafka.BodyAs[order](message)

	if err != nil || got != (order{ID: 9007199254740993, Status: "paid"}) {
		t.Errorf("got %+v, %v", got, err)
	}
}

func TestBodyAsConvertsBodiesWithoutPayload(t *testing.T) {
	type order struct {
		ID int `json:"id"`
	}
	message := &kafka.ConsumerMessage{Body: map[string]any{"id": 1}}

	got, err := kafka.BodyAs[order](message)

	if err != nil || got.ID != 1 {
		t.Errorf("got %+v, %v", got, err)
	}
}

func TestBodyAsReturnsBodiesOfTheRequestedType(t *testing.T) {
	message := &kafka.ConsumerMessage{Payload: []byte("raw"), Body: "raw"}

	got, err := kafka.BodyAs[string](message)

	if err != nil || got != "raw" {
		t.Errorf("got %q, %v", got, err)
	}
}

func TestConsumedMessagesReadTheirIDFromTheirHeaders(t *testing.T) {
	message := &kafka.ConsumerMessage{Headers: map[string]string{"laravel-kafka::message-id": "abc"}}

	if message.ID() != "abc" {
		t.Errorf("got id %q", message.ID())
	}
}

func TestTheJSONSerializerEncodesTheBody(t *testing.T) {
	payload, err := kafka.JSONSerializer{}.Serialize(context.Background(), kafka.NewMessage().WithBody(map[string]any{"id": 1}))
	if err != nil || string(payload) != `{"id":1}` {
		t.Errorf("got %s, %v", payload, err)
	}

	payload, err = kafka.JSONSerializer{}.Serialize(context.Background(), kafka.NewMessage())
	if err != nil || payload != nil {
		t.Errorf("got %q, %v for a nil body, want a tombstone", payload, err)
	}
}

func TestTheJSONDeserializerDecodesThePayload(t *testing.T) {
	body, err := kafka.JSONDeserializer{}.Deserialize(context.Background(), &kafka.ConsumerMessage{Payload: []byte(`{"id":1}`)})
	if err != nil || body.(map[string]any)["id"] != float64(1) {
		t.Errorf("got %v, %v", body, err)
	}

	_, err = kafka.JSONDeserializer{}.Deserialize(context.Background(), &kafka.ConsumerMessage{Topic: "orders", Payload: []byte(`{`)})
	if err == nil {
		t.Error("an invalid payload was deserialized")
	}
}

func TestTheRawSerializerPublishesBytesAndStrings(t *testing.T) {
	serializer := kafka.RawSerializer{}

	for _, body := range []any{"hello", []byte("hello")} {
		payload, err := serializer.Serialize(context.Background(), kafka.NewMessage().WithBody(body))
		if err != nil || string(payload) != "hello" {
			t.Errorf("got %q, %v for %T", payload, err, body)
		}
	}

	if _, err := serializer.Serialize(context.Background(), kafka.NewMessage().WithBody(1)); err == nil {
		t.Error("an int body was serialized")
	}
}
