package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// Producer publishes messages to a Kafka cluster. Each connection shares a
// Producer, created on first use. Get it with [Connection.Producer].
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
	// synchronous owns the lazily created client for sends that don't wait
	// for a batch. It has its own fatal error recovery.
	synchronous *connection
	// Both clients share the topic queues until their deliveries complete.
	queues *topicQueues
	// Only the main client with default batching can start a batch early.
	flushBatch func(int) int
	// The immediate client releases the topic before notifying the sender.
	// A MessagePublished listener may itself enqueue another message.
	receipts  chan ckafka.Event
	pendingMu sync.Mutex
	pending   map[*syncReceipt]struct{}
	// Once Client is exposed, raw sends may also be in the client's queue.
	exposed atomic.Bool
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

func newProducer(ctx context.Context, conn *connection) (*Producer, error) {
	cfg := conn.config
	configMap := toConfigMap(cfg.producerOptions())
	// The Go client can skip the rest of a batch when reports are disabled,
	// including acknowledgments destined for a private delivery channel.
	for key, required := range map[string]bool{"delivery.report.only.error": false, "go.delivery.reports": true} {
		if value, ok := configMap[key].(string); ok {
			enabled, err := strconv.ParseBool(value)
			if err != nil {
				return nil, fmt.Errorf("kafka: invalid %s for the %q connection: %w", key, conn.name, err)
			}
			if enabled != required {
				return nil, fmt.Errorf("kafka: %s=%t disables delivery reports needed by the %q connection", key, enabled, conn.name)
			}
			configMap[key] = enabled
		}
	}
	if conn.queues != nil {
		configMap["linger.ms"] = 0
		// Sync sends use private delivery channels. Avoid allocating a
		// second pair of million-entry channels for this client's events.
		configMap["go.produce.channel.size"] = 0
		configMap["go.events.channel.size"] = 64
	}
	if cfg.OnLog != nil {
		configMap["go.logs.channel.enable"] = true
	}
	client, err := ckafka.NewProducer(&configMap)
	if err != nil {
		return nil, fmt.Errorf("kafka: creating the producer of the %q connection: %w", conn.name, err)
	}

	serializer := cfg.Producer.Serializer
	if serializer == nil {
		serializer = JSONSerializer{}
	}
	p := &Producer{
		connection:    conn.name,
		config:        cfg,
		idKey:         conn.idKey,
		client:        client,
		serializer:    serializer,
		queues:        conn.queues,
		transactional: cfg.Transactional(),
		ctx:           context.WithoutCancel(ctx),
		done:          make(chan struct{}),
	}
	// Keep one client for transactions, explicit batching settings and
	// connection-wide statistics.
	stats := configMap["statistics.interval.ms"]
	if conn.queues != nil {
		p.receipts = make(chan ckafka.Event)
		p.pending = make(map[*syncReceipt]struct{})
		go p.handleReceipts()
	} else if !p.transactional && configMap["linger.ms"] == nil && configMap["queue.buffering.max.ms"] == nil &&
		(stats == nil || stats == "0") {
		p.queues = &topicQueues{topics: make(map[string]topicQueue)}
		p.synchronous = &connection{name: conn.name, config: cfg, idKey: conn.idKey, queues: p.queues}
		p.flushBatch = client.Flush
	}
	var handlers sync.WaitGroup
	handlers.Go(p.handleEvents)
	if cfg.OnLog != nil {
		handlers.Go(func() { handleLogs(p.ctx, client.Logs(), cfg.OnLog) })
	}
	go func() {
		handlers.Wait()
		// Client can also be closed directly. Let any enqueue already
		// using the producer finish before retiring its sync client.
		p.transactions.Lock()
		p.usage.Lock()
		p.closed = true
		p.usage.Unlock()
		p.transactions.Unlock()
		if p.synchronous != nil {
			p.synchronous.close()
		}
		if p.receipts != nil {
			// The receipt handler finishes any unreported sends before it
			// closes done. No native poller or flush can still be sending.
			close(p.receipts)
			return
		}
		close(p.done)
	}()

	return p, nil
}

// Client returns the main confluent-kafka-go producer used by Produce and
// transactions. Use [Producer.Flush] to flush both it and any client used
// for synchronous sends. Both close when the connection replaces the producer.
func (p *Producer) Client() *ckafka.Producer {
	p.exposed.Store(true)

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
	return p.stuck.Load() || p.client.IsClosed() || p.HasFatalError()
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
	if !p.closed && !p.client.IsClosed() {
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

// ProduceSync waits for Kafka to acknowledge message. By default it skips
// the batching delay or joins an earlier batch on the same topic. It can
// start that batch early when no other topics are queued on the main client.
// Transactions, explicit linger settings and statistics use the main client.
func (p *Producer) ProduceSync(ctx context.Context, message *Message, serializer Serializer) error {
	delivery := make(chan ckafka.Event, 1)
	if err := p.produce(ctx, message, serializer, delivery); err != nil {
		return err
	}

	if report, ok := p.waitForDelivery(delivery, ctx.Done()); ok {
		return p.report(report, true)
	}

	// Canceling the wait does not cancel the send. Report its outcome
	// in the background just like an asynchronous send.
	go func() {
		report, _ := p.waitForDelivery(delivery, nil)
		_ = p.report(report, false)
	}()

	return ctx.Err()
}

func (p *Producer) waitForDelivery(delivery <-chan ckafka.Event, canceled <-chan struct{}) (*ckafka.Message, bool) {
	var event ckafka.Event
	select {
	case event = <-delivery:
	case <-p.done:
		// A final delivery may already be buffered when close completes.
		select {
		case event = <-delivery:
		default:
		}
	case <-canceled:
		return nil, false
	}
	report, _ := event.(*ckafka.Message)

	return report, true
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
		Opaque:         publishedID(message.ID()),
	}
	if message.Key() != "" {
		record.Key = []byte(message.Key())
	}

	if err := p.enqueue(ctx, record, delivery); err != nil {
		return fmt.Errorf("kafka: publishing the message to %s: %w", topic, err)
	}

	dispatch(ctx, MessagePublished{Message: message, Connection: p.connection})

	return nil
}

// publishedID distinguishes our reports from messages sent through Client.
type publishedID string

// enqueue keeps asynchronous traffic on the batching client. The first
// caller switching a topic back to it waits for earlier immediate sends.
// Subsequent sends join that queue, so a busy topic cannot starve the switch.
func (p *Producer) enqueue(ctx context.Context, record *ckafka.Message, delivery chan ckafka.Event) error {
	if p.synchronous == nil {
		return p.send(ctx, record, delivery)
	}
	if delivery != nil {
		if handled, err := p.tryImmediate(ctx, record, delivery); handled {
			return err
		}
	}

	topic := topicOf(record.TopicPartition)
	if drained := p.queues.reserveMain(topic); drained != nil {
		select {
		case <-drained:
		case <-ctx.Done():
			p.queues.release(topic, false)
			return ctx.Err()
		case <-p.done:
			p.queues.release(topic, false)
			return p.errClosed()
		}
	}
	err := p.send(ctx, record, delivery)
	if err != nil {
		p.queues.release(topic, false)
	}

	return err
}

// tryImmediate returns false when the main client should take the message.
// A failed reservation is released before joining the main queue, so even
// concurrent callers can fall back if the second client cannot start.
func (p *Producer) tryImmediate(ctx context.Context, record *ckafka.Message, delivery chan ckafka.Event) (bool, error) {
	p.usage.RLock()
	defer p.usage.RUnlock()
	if p.closed || p.client.IsClosed() {
		return true, p.errClosed()
	}

	topic := topicOf(record.TopicPartition)
	// Raw sends can have private delivery channels. Only bypass the
	// exposed client when its entire queue is empty.
	if (p.exposed.Load() && p.client.Len() != 0) || !p.queues.reserveImmediate(topic) {
		return false, nil
	}
	id := record.Opaque.(publishedID)
	record.Opaque = &syncReceipt{topic: topic, id: string(id), delivery: delivery}
	for range 2 {
		producer, err := p.synchronous.producer(p.ctx)
		if err != nil {
			break
		}
		err = producer.send(ctx, record, producer.receipts)
		if err == nil {
			return true, nil
		}
		// A concurrent sender may have replaced this client since lookup.
		if ctx.Err() != nil || !producer.replaceable() {
			p.queues.release(topic, true)
			return true, err
		}
	}
	p.queues.release(topic, true)
	record.Opaque = id

	return false, nil
}

type syncReceipt struct {
	topic    string
	id       string
	delivery chan ckafka.Event
}

// Release the topic independently of the caller, which may be waiting for
// another send from a MessagePublished listener or may have canceled.
func (p *Producer) handleReceipts() {
	for event := range p.receipts {
		message := event.(*ckafka.Message)
		receipt := message.Opaque.(*syncReceipt)
		p.forget(receipt)
		p.queues.release(receipt.topic, true)
		message.Opaque = receipt.id
		receipt.delivery <- message
	}
	// A short flush during fatal recovery can leave reports unserved.
	// Only release this client's sends, never its replacement's.
	for receipt := range p.pending {
		p.queues.release(receipt.topic, true)
		receipt.delivery <- nil
	}
	close(p.done)
}

func (p *Producer) forget(receipt *syncReceipt) {
	p.pendingMu.Lock()
	delete(p.pending, receipt)
	p.pendingMu.Unlock()
}

type topicQueues struct {
	mu         sync.Mutex
	topics     map[string]topicQueue
	mainTopics int // Topics with messages on the batching client.
	flushing   string
}

type topicQueue struct {
	main      int
	immediate int
	drained   chan struct{}
	busy      bool
}

func (q *topicQueues) reserveImmediate(topic string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	queue := q.topics[topic]
	if queue.main != 0 {
		return false
	}
	queue.immediate++
	q.topics[topic] = queue

	return true
}

func (q *topicQueues) reserveMain(topic string) <-chan struct{} {
	q.mu.Lock()
	defer q.mu.Unlock()
	queue := q.topics[topic]
	if queue.main == 0 {
		q.mainTopics++
	}
	queue.main++
	// If new sends arrive during an early flush, let this topic batch
	// normally until it drains. Repeated flushes would defeat linger.
	if q.flushing == topic {
		queue.busy = true
	}
	if queue.immediate > 0 && queue.drained == nil {
		queue.drained = make(chan struct{})
	}
	q.topics[topic] = queue

	return queue.drained
}

func (q *topicQueues) release(topic string, immediate bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	queue := q.topics[topic]
	if immediate {
		queue.immediate--
		if queue.immediate == 0 && queue.drained != nil {
			close(queue.drained)
			queue.drained = nil
		}
	} else {
		queue.main--
		if queue.main == 0 {
			q.mainTopics--
		}
	}
	if queue.immediate == 0 && queue.main == 0 {
		delete(q.topics, topic)
	} else {
		q.topics[topic] = queue
	}
}

// The Go client rounds the remaining timeout down to whole milliseconds.
// A 2 ms timeout gives the native flush about 1 ms. If the broker thread
// misses that window, normal batching continues. Polling for events can
// take longer than the requested timeout.
const batchPoll = 2 * time.Millisecond

// Flush affects the whole client. Only start a batch early when the sync
// send joined earlier messages and no other topic is waiting to batch.
// Once Client is exposed, raw sends can bypass our topic counts.
func (p *Producer) tryFlushBatch(ctx context.Context, topic string) {
	if p.flushBatch == nil || p.exposed.Load() || ctx.Err() != nil {
		return
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < batchPoll {
		return
	}
	q := p.queues
	q.mu.Lock()
	queue := q.topics[topic]
	// Polling also forwards reports to Events. Leave room for the
	// outstanding messages if a listener is slow to drain the channel.
	events := p.client.Events()
	if q.mainTopics != 1 || queue.main < 2 || queue.busy || q.flushing != "" ||
		queue.main > cap(events)-len(events) {
		q.mu.Unlock()
		return
	}
	q.flushing = topic
	q.mu.Unlock()

	p.flushBatch(int(batchPoll.Milliseconds()))

	q.mu.Lock()
	q.flushing = ""
	q.mu.Unlock()
}

// send waits for space when librdkafka's queue is full.
func (p *Producer) send(ctx context.Context, record *ckafka.Message, delivery chan ckafka.Event) (err error) {
	p.usage.RLock()
	defer p.usage.RUnlock()
	if p.closed || p.client.IsClosed() {
		return p.errClosed()
	}
	if p.receipts != nil {
		receipt := record.Opaque.(*syncReceipt)
		p.pendingMu.Lock()
		p.pending[receipt] = struct{}{}
		p.pendingMu.Unlock()
		defer func() {
			if err != nil {
				p.forget(receipt)
			}
		}()
	}

	for {
		err := p.client.Produce(record, delivery)
		if err == nil {
			if delivery != nil {
				// The private report determines success even if the poll times out.
				p.tryFlushBatch(ctx, topicOf(record.TopicPartition))
			}
			return nil
		}
		var kafkaErr ckafka.Error
		if !errors.As(err, &kafkaErr) || kafkaErr.Code() != ckafka.ErrQueueFull {
			return p.observe(err)
		}
		p.client.Flush(100)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// headers returns the headers of message, with its id, in a stable order.
func (p *Producer) headers(message *Message) []ckafka.Header {
	if len(message.headers) == 0 && message.ID() != "" {
		return []ckafka.Header{{Key: p.idKey, Value: []byte(message.ID())}}
	}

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
	retries := max(p.config.Producer.FlushRetries, 1)
	timeout := p.config.Producer.FlushTimeout
	if timeout <= 0 {
		timeout = time.Second
	}
	for attempt := 1; ; attempt++ {
		started := time.Now()
		undelivered := p.flushAttempt(timeout)
		// Canceling a synchronous wait can leave a delivery in flight.
		// Both clients share the connection's timeout and retry budget.
		if p.synchronous != nil {
			if client := p.synchronous.activeProducer(); client != nil {
				undelivered += client.flushAttempt(timeout - time.Since(started))
			}
		}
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

// flushAttempt starts with a short poll. The client's background poller can
// take the last delivery report while Flush waits up to 100 ms for another
// event. Checking the queue sooner avoids that wait when a consumer flushes
// after each message. Slower deliveries get the rest of the same timeout.
func (p *Producer) flushAttempt(timeout time.Duration) int {
	p.usage.RLock()
	defer p.usage.RUnlock()
	if p.closed || p.client.IsClosed() {
		return 0
	}
	if pending := p.client.Len(); pending == 0 || timeout <= 0 {
		return pending
	}

	const firstPoll = 5 * time.Millisecond
	if timeout <= firstPoll {
		return p.client.Flush(int(timeout.Milliseconds()))
	}

	started := time.Now()
	undelivered := p.client.Flush(int(firstPoll.Milliseconds()))
	remaining := timeout.Milliseconds() - time.Since(started).Milliseconds()
	if undelivered > 0 && remaining > 0 {
		return p.client.Flush(int(remaining))
	}

	return undelivered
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
	if published, ok := message.Opaque.(publishedID); ok {
		id = string(published)
		if p.queues != nil {
			p.queues.release(topicOf(message.TopicPartition), false)
		}
	}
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
