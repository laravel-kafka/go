package kafka

import (
	"errors"
	"fmt"
	"testing"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func TestProducersRecordTheFatalErrorsTheyObserve(t *testing.T) {
	tests := map[string]struct {
		err   error
		fatal bool
	}{
		"nil":             {nil, false},
		"other error":     {errors.New("the payment was declined"), false},
		"retriable error": {ckafka.NewError(ckafka.ErrTimedOut, "timed out", false), false},
		"fatal error":     {ckafka.NewError(ckafka.ErrFenced, "fenced", true), true},
		"wrapped fatal":   {fmt.Errorf("committing: %w", ckafka.NewError(ckafka.ErrFenced, "fenced", true)), true},
		"produce refused": {ckafka.NewError(ckafka.ErrFatal, "fatal error", false), true},
	}

	for name, test := range tests {
		p := &Producer{}
		if got := p.observe(test.err); got != test.err {
			t.Errorf("%s: observe returned %v, want the given error", name, got)
		}
		if got := p.fatal.Load(); got != test.fatal {
			t.Errorf("%s: fatal = %v, want %v", name, got, test.fatal)
		}
	}
}
