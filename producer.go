package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// Producer publishes messages to a Kafka cluster. Each connection has a single
// producer, created on first use and shared by every message published
// through the connection. Get it with [Connection.Producer].
//
// After a fatal error, such as being fenced off by a newer producer with the
// same transactional.id, librdkafka can't use the producer anymore. The
// connection then closes it and creates a new one the next time it needs a
// producer, so get the producer from the connection again instead of keeping
// it. The same happens when a transaction commit or abort timed out on every
// attempt, as librdkafka then rejects any other transaction on the producer.
type Producer struct {
	connection string
	config     *ConnectionConfig
	idKey      string
	client     *ckafka.Producer
	serializer Serializer
	// ctx carries the application to the events dispatched from librdkafka's
	// reports, which arrive after the code that published the message
	// returned.
	ctx context.Context

	// transactions runs the transactions of the producer one at a time.
	transactions      sync.Mutex
	transactionsReady bool
	// transactional tells whether the producer has a transactional.id, so it
	// only publishes messages inside transactions, and inTransaction whether
	// a transaction runs and is not being committed or aborted yet.
	transactional bool
	inTransaction atomic.Bool

	// fatal tells whether the producer hit a fatal error, and stuck whether a
	// commit or an abort timed out on every attempt, which librdkafka keeps
	// running, rejecting any other transaction until it ends. The connection
	// replaces such a producer.
	fatal atomic.Bool
	stuck atomic.Bool
	// usage keeps the client open while it is used, and closed tells whether
	// it was closed after a fatal error or a stuck transaction.
	usage  sync.RWMutex
	closed bool
	// done is closed once the goroutines reading the client's channels end.
	done chan struct{}
}

// CouldNotPublishError is returned when a flush gives up with messages still
// undelivered.
type CouldNotPublishError struct {
	Connection  string
	Undelivered int
}

func (e *CouldNotPublishError) Error() string {
	return fmt.Sprintf("kafka: %d messages of the %q connection were not delivered when flushing its producer", e.Undelivered, e.Connection)
}

// DeliveryReport tells whether Kafka acknowledged a published message.
type DeliveryReport struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       string
	MessageID string
	// Err is why the message could not be delivered, or nil once Kafka
	// acknowledged it.
	Err error
}

// LogEvent is a log line of librdkafka.
type LogEvent struct {
	Name      string
	Tag       string
	Message   string
	Level     int
	Timestamp time.Time
}

func newProducer(ctx context.Context, name string, cfg *ConnectionConfig, idKey string) (*Producer, error) {
	configMap := toConfigMap(cfg.producerOptions())
	if cfg.OnLog != nil {
		configMap["go.logs.channel.enable"] = true
	}
	client, err := ckafka.NewProducer(&configMap)
	if err != nil {
		return nil, fmt.Errorf("kafka: creating the producer of the %q connection: %w", name, err)
	}

	serializer := cfg.Producer.Serializer
	if serializer == nil {
		serializer = JSONSerializer{}
	}
	p := &Producer{
		connection:    name,
		config:        cfg,
		idKey:         idKey,
		client:        client,
		serializer:    serializer,
		transactional: cfg.Transactional(),
		ctx:           context.WithoutCancel(ctx),
		done:          make(chan struct{}),
	}
	var handlers sync.WaitGroup
	handlers.Go(p.handleEvents)
	if cfg.OnLog != nil {
		handlers.Go(func() { handleLogs(p.ctx, client.Logs(), cfg.OnLog) })
	}
	go func() {
		handlers.Wait()
		close(p.done)
	}()

	return p, nil
}

// Client returns the confluent-kafka-go producer, for what this package
// doesn't cover. It is closed once the connection replaces the producer after
// a fatal error or a stuck transaction.
func (p *Producer) Client() *ckafka.Producer {
	return p.client
}

// HasFatalError tells whether the producer hit a fatal error, after which
// librdkafka can't use it anymore.
func (p *Producer) HasFatalError() bool {
	if p.fatal.Load() {
		return true
	}

	p.usage.RLock()
	defer p.usage.RUnlock()
	if !p.closed && p.client.GetFatalError() != nil {
		p.fatal.Store(true)
	}

	return p.fatal.Load()
}

// replaceable tells whether the connection must replace the producer, after a
// fatal error, or after a commit or an abort that timed out on every attempt.
func (p *Producer) replaceable() bool {
	return p.stuck.Load() || p.HasFatalError()
}

// observe records err when it is a fatal error of librdkafka, and returns it.
func (p *Producer) observe(err error) error {
	var kafkaErr ckafka.Error
	if errors.As(err, &kafkaErr) && (kafkaErr.IsFatal() || kafkaErr.Code() == ckafka.ErrFatal) {
		p.fatal.Store(true)
	}

	return err
}

// errClosed is returned by a producer used after the connection closed it.
func (p *Producer) errClosed() error {
	return fmt.Errorf("kafka: the producer of the %q connection was closed after a fatal error or a transaction that timed out: get the producer from the connection again", p.connection)
}

// close closes the producer once its running transaction, if any, ends. The
// messages it still has are purged, as librdkafka can't deliver them after a
// fatal error, and the next producer takes over a transaction stuck in a
// commit or an abort, and their delivery reports handled as failures before the
// client is closed, which ends the goroutines reading its channels.
func (p *Producer) close() {
	p.transactions.Lock()
	p.usage.Lock()
	if !p.closed {
		p.closed = true
		_ = p.client.Purge(ckafka.PurgeQueue | ckafka.PurgeInFlight)
		timeout := p.config.Producer.FlushTimeout
		if timeout <= 0 {
			timeout = time.Second
		}
		p.client.Flush(int(timeout.Milliseconds()))
		p.client.Close()
	}
	p.usage.Unlock()
	p.transactions.Unlock()

	<-p.done
}

// Produce serializes message, with serializer or the connection's serializer
// when nil, and queues it to be delivered in the background. On a connection
// with a transactional.id, it returns a [*TransactionRequiredError] outside of
// a transaction.
func (p *Producer) Produce(ctx context.Context, message *Message, serializer Serializer) error {
	return p.produce(ctx, message, serializer, nil)
}

// ProduceSync produces message like Produce, and waits until Kafka
// acknowledges it, returning the reason it could not be delivered otherwise.
func (p *Producer) ProduceSync(ctx context.Context, message *Message, serializer Serializer) error {
	delivery := make(chan ckafka.Event, 1)
	if err := p.produce(ctx, message, serializer, delivery); err != nil {
		return err
	}

	select {
	case event := <-delivery:
		report, _ := event.(*ckafka.Message)

		return p.report(report, true)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Producer) produce(ctx context.Context, message *Message, serializer Serializer, delivery chan ckafka.Event) error {
	if p.transactional && !p.inTransaction.Load() {
		return &TransactionRequiredError{Connection: p.connection}
	}

	// An id set in the message id header, such as one that already identifies
	// the operation in the application, is the message's id.
	if id, ok := message.Header(p.idKey); ok && id != message.ID() {
		message = message.clone().WithID(id)
	}
	dispatch(ctx, PublishingMessage{Message: message, Connection: p.connection})

	if serializer == nil {
		serializer = p.serializer
	}
	payload, err := serializer.Serialize(ctx, message)
	if err != nil {
		return fmt.Errorf("kafka: serializing the message to %s: %w", message.Topic(), err)
	}

	topic := message.Topic()
	record := &ckafka.Message{
		TopicPartition: ckafka.TopicPartition{Topic: &topic, Partition: message.Partition()},
		Value:          payload,
		Headers:        p.headers(message),
		Opaque:         message.ID(),
	}
	if message.Key() != "" {
		record.Key = []byte(message.Key())
	}

	if err := p.enqueue(ctx, record, delivery); err != nil {
		return fmt.Errorf("kafka: publishing the message to %s: %w", topic, p.observe(err))
	}

	dispatch(ctx, MessagePublished{Message: message, Connection: p.connection})

	return nil
}

// enqueue queues record on the client. librdkafka refuses messages while its
// queue is full, so it waits for some of them to be delivered, as the PHP
// package blocks.
func (p *Producer) enqueue(ctx context.Context, record *ckafka.Message, delivery chan ckafka.Event) error {
	p.usage.RLock()
	defer p.usage.RUnlock()
	if p.closed {
		return p.errClosed()
	}

	for {
		err := p.client.Produce(record, delivery)
		var kafkaErr ckafka.Error
		if !errors.As(err, &kafkaErr) || kafkaErr.Code() != ckafka.ErrQueueFull {
			return err
		}
		p.client.Flush(100)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// headers returns the headers of message, with its id, in a stable order.
func (p *Producer) headers(message *Message) []ckafka.Header {
	headers := message.Headers()
	if _, ok := headers[p.idKey]; !ok && message.ID() != "" {
		headers[p.idKey] = message.ID()
	}

	result := make([]ckafka.Header, 0, len(headers))
	for _, name := range slices.Sorted(maps.Keys(headers)) {
		result = append(result, ckafka.Header{Key: name, Value: []byte(headers[name])})
	}

	return result
}

// Flush waits until every queued message is delivered, waiting up to the
// connection's flush timeout and trying again up to its flush retries. When
// messages are still undelivered, it dispatches [PublishingFailed] and
// returns a [*CouldNotPublishError].
func (p *Producer) Flush(ctx context.Context) error {
	p.usage.RLock()
	defer p.usage.RUnlock()
	// Closing the producer handles the delivery reports of its messages.
	if p.closed || p.client.Len() == 0 {
		return nil
	}

	retries := max(p.config.Producer.FlushRetries, 1)
	timeout := p.config.Producer.FlushTimeout
	if timeout <= 0 {
		timeout = time.Second
	}
	for attempt := 1; ; attempt++ {
		undelivered := p.client.Flush(int(timeout.Milliseconds()))
		if undelivered == 0 {
			return nil
		}
		if attempt >= retries {
			err := &CouldNotPublishError{Connection: p.connection, Undelivered: undelivered}
			dispatch(ctx, PublishingFailed{Err: err, Connection: p.connection})

			return err
		}
		if err := sleep(ctx, p.config.Producer.FlushRetrySleep); err != nil {
			return err
		}
	}
}

// handleEvents handles the delivery reports, errors and statistics of the
// producer until it is closed.
func (p *Producer) handleEvents() {
	for event := range p.client.Events() {
		switch e := event.(type) {
		case *ckafka.Message:
			_ = p.report(e, false)
		case ckafka.Error:
			_ = p.observe(e)
			reportError(p.ctx, p.config.OnError, KafkaErrorOccurred{Err: e, Connection: p.connection})
		case *ckafka.Stats:
			reportStatistics(p.ctx, p.config.OnStatistics, StatisticsReported{Connection: p.connection}, e.String())
		}
	}
}

// report handles the delivery report of a message, and returns why it could
// not be delivered. A failure is logged unless it is returned to the code
// that published the message, as ProduceSync does, so it is reported once.
func (p *Producer) report(message *ckafka.Message, returned bool) error {
	if message == nil {
		return errors.New("kafka: the producer was closed before the message was delivered")
	}

	id, _ := message.Opaque.(string)
	report := DeliveryReport{
		Topic:     topicOf(message.TopicPartition),
		Partition: message.TopicPartition.Partition,
		Offset:    int64(message.TopicPartition.Offset),
		Key:       string(message.Key),
		MessageID: id,
		Err:       message.TopicPartition.Error,
	}
	if p.config.OnDeliveryReport != nil {
		p.config.OnDeliveryReport(p.ctx, report)
	}

	if report.Err == nil {
		dispatch(p.ctx, MessageDelivered{
			Topic:      report.Topic,
			Partition:  report.Partition,
			Offset:     report.Offset,
			Key:        report.Key,
			MessageID:  report.MessageID,
			Connection: p.connection,
		})

		return nil
	}

	if code := errorCode(report.Err); !returned && code != ckafka.ErrPurgeQueue && code != ckafka.ErrPurgeInflight {
		slog.ErrorContext(p.ctx, "Kafka could not deliver a message.", "topic", report.Topic, "message_id", report.MessageID, "connection", p.connection, "error", report.Err)
	}
	dispatch(p.ctx, MessageDeliveryFailed{
		Topic:      report.Topic,
		Partition:  report.Partition,
		Key:        report.Key,
		Payload:    message.Value,
		Headers:    headerMap(message.Headers),
		Err:        report.Err,
		MessageID:  report.MessageID,
		Connection: p.connection,
	})

	return fmt.Errorf("kafka: delivering the message to %s: %w", report.Topic, report.Err)
}

// reportError passes an error librdkafka reported to callback, or logs it
// without one, as librdkafka does without an error callback, so errors such
// as unreachable brokers or missing topics aren't silent.
func reportError(ctx context.Context, callback func(ctx context.Context, err error), event KafkaErrorOccurred) {
	if callback != nil {
		callback(ctx, event.Err)
	} else {
		logError(ctx, event)
	}
	dispatch(ctx, event)
}

func logError(ctx context.Context, event KafkaErrorOccurred) {
	level := slog.LevelWarn
	var kafkaErr ckafka.Error
	if errors.As(event.Err, &kafkaErr) && kafkaErr.IsFatal() {
		level = slog.LevelError
	}
	attrs := []any{"connection", event.Connection, "error", event.Err}
	if event.Consumer != nil {
		attrs = append(attrs, "consumer", event.Consumer.Name())
	}
	slog.Log(ctx, level, "Kafka reported an error.", attrs...)
}

func reportStatistics(ctx context.Context, callback func(ctx context.Context, statistics string), event StatisticsReported, statistics string) {
	if callback != nil {
		callback(ctx, statistics)
	}
	_ = json.Unmarshal([]byte(statistics), &event.Statistics)
	dispatch(ctx, event)
}

func handleLogs(ctx context.Context, logs chan ckafka.LogEvent, callback func(ctx context.Context, log LogEvent)) {
	for log := range logs {
		callback(ctx, LogEvent{Name: log.Name, Tag: log.Tag, Message: log.Message, Level: log.Level, Timestamp: log.Timestamp})
	}
}

func toConfigMap(options map[string]any) ckafka.ConfigMap {
	configMap := ckafka.ConfigMap{}
	for name, value := range options {
		configMap[name] = optionString(value)
	}

	return configMap
}

// errorCode returns the librdkafka code of err, or ErrNoError.
func errorCode(err error) ckafka.ErrorCode {
	var kafkaErr ckafka.Error
	if errors.As(err, &kafkaErr) {
		return kafkaErr.Code()
	}

	return ckafka.ErrNoError
}

func topicOf(partition ckafka.TopicPartition) string {
	if partition.Topic == nil {
		return ""
	}

	return *partition.Topic
}

func headerMap(headers []ckafka.Header) map[string]string {
	result := make(map[string]string, len(headers))
	for _, header := range headers {
		result[header.Key] = string(header.Value)
	}

	return result
}

// sleep waits for d, or until ctx ends.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
