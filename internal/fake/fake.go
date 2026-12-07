// Package fake holds the state of the Kafka fake, shared by the kafka package,
// which records into it, and the kafkatest package, which installs it and
// asserts on it.
package fake

import (
	"context"
	"sync"
)

// State records the messages an application published, and holds the
// messages its consumers receive. It is safe for concurrent use.
type State[M, C any] struct {
	mu        sync.Mutex
	published []M
	messages  []C
}

// Record records a published message.
func (s *State[M, C]) Record(message M) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.published = append(s.published, message)
}

// Published returns the published messages, in the order they were published.
func (s *State[M, C]) Published() []M {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]M(nil), s.published...)
}

// Receive adds messages for consumers to receive.
func (s *State[M, C]) Receive(messages ...C) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.messages = append(s.messages, messages...)
}

// Messages returns the messages consumers receive.
func (s *State[M, C]) Messages() []C {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]C(nil), s.messages...)
}

// Install installs state in the application ctx carries, and reports false
// when the application has a fake already. The kafka package sets it.
var Install func(ctx context.Context, state any) bool
