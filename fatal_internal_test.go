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

func TestRetriableErrorsAreRetriedUpToTheAttempts(t *testing.T) {
	temporary := errors.New("the coordinator is loading")
	fenced := errors.New("fenced by a newer producer")
	retry := func(err error) bool { return errors.Is(err, temporary) }
	tests := map[string]struct {
		results []error
		calls   int
		want    error
	}{
		"success":                 {[]error{nil}, 1, nil},
		"retried then successful": {[]error{temporary, temporary, nil}, 3, nil},
		"attempts exhausted":      {[]error{temporary, temporary, temporary, nil}, 3, temporary},
		"other errors":            {[]error{fenced, nil}, 1, fenced},
	}

	for name, test := range tests {
		calls := 0
		err := retryWhen(3, retry, func() error {
			calls++

			return test.results[calls-1]
		})
		if calls != test.calls {
			t.Errorf("%s: ran %d times, want %d", name, calls, test.calls)
		}
		if !errors.Is(err, test.want) {
			t.Errorf("%s: got %v, want %v", name, err, test.want)
		}
	}
}
