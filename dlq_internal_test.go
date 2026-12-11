package kafka

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

type contextError struct{ headers map[string]string }

func (e contextError) Error() string { return "fail" }

func (e contextError) DLQHeaders() map[string]string { return e.headers }

func TestDLQHeadersDescribeTheOriginalMessageAndTheFailure(t *testing.T) {
	message := &ConsumerMessage{
		Topic:     "orders",
		Partition: 3,
		Offset:    42,
		Timestamp: time.UnixMilli(1_700_000_000_000),
		Attempts:  3,
	}

	got := dlqHeaders(message, map[string]string{"x-trace": "trace"}, fmt.Errorf("storing: %w", errors.New("fail")), "billing", time.UnixMilli(1_800_000_000_123))

	want := map[string]string{
		"x-trace":                  "trace",
		DLQHeaderOriginalTopic:     "orders",
		DLQHeaderOriginalPartition: "3",
		DLQHeaderOriginalOffset:    "42",
		DLQHeaderOriginalTimestamp: "1700000000000",
		DLQHeaderConsumerGroup:     "billing",
		DLQHeaderAttempts:          "3",
		DLQHeaderFailedAt:          "1800000000123",
		DLQHeaderErrorType:         "*errors.errorString",
		DLQHeaderErrorMessage:      "storing: fail",
		DLQHeaderErrorCode:         "0",
	}
	if !maps.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestDLQHeadersOfErrorsCantOverwriteTheFailureHeaders(t *testing.T) {
	headers := map[string]string{"x-original": "original", DLQHeaderConsumerGroup: "spoofed"}
	failure := contextError{headers: map[string]string{
		"context_key":          "context_value",
		"x-original":           "overwritten",
		"":                     "empty name",
		DLQHeaderOriginalTopic: "spoofed",
	}}

	got := dlqHeaders(&ConsumerMessage{Topic: "orders", Attempts: 1}, headers, failure, "", time.Now())

	if got["context_key"] != "context_value" || got["x-original"] != "overwritten" {
		t.Errorf("got %v, want the headers of the error over the original ones", got)
	}
	if got[DLQHeaderOriginalTopic] != "orders" {
		t.Errorf("original topic = %q, want orders", got[DLQHeaderOriginalTopic])
	}
	if _, ok := got[""]; ok {
		t.Error("kept a header with an empty name")
	}
	if _, ok := got[DLQHeaderConsumerGroup]; ok {
		t.Errorf("kept the consumer group %q of the original headers for a consumer without a group", got[DLQHeaderConsumerGroup])
	}
	if headers["x-original"] != "original" {
		t.Error("changed the headers of the original message")
	}
}

func TestDLQHeadersOmitWhatIsUnknown(t *testing.T) {
	for name, timestamp := range map[string]time.Time{
		"zero":       {},
		"librdkafka": time.UnixMilli(-1),
	} {
		got := dlqHeaders(&ConsumerMessage{Topic: "orders", Timestamp: timestamp}, nil, errors.New("fail"), "", time.Now())

		if _, ok := got[DLQHeaderOriginalTimestamp]; ok {
			t.Errorf("%s timestamp: got original timestamp %q", name, got[DLQHeaderOriginalTimestamp])
		}
		if _, ok := got[DLQHeaderConsumerGroup]; ok {
			t.Errorf("%s timestamp: got consumer group %q", name, got[DLQHeaderConsumerGroup])
		}
		if got[DLQHeaderOriginalOffset] != "0" || got[DLQHeaderAttempts] != "1" {
			t.Errorf("%s timestamp: got %v", name, got)
		}
	}
}

func TestDLQHeadersCutLongErrorMessagesWithoutSplittingCharacters(t *testing.T) {
	got := dlqHeaders(&ConsumerMessage{}, nil, errors.New("a"+strings.Repeat("é", 5000)), "", time.Now())[DLQHeaderErrorMessage]

	if len(got) != 4095 || !utf8.ValidString(got) {
		t.Errorf("got %d bytes, valid UTF-8: %t", len(got), utf8.ValidString(got))
	}
}
