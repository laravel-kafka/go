package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/google/uuid"
	laravel "go.laravel.com"
)

// StopReason is why a consumer stopped consuming.
type StopReason string

// The reasons a consumer stops.
const (
	// StopRequested means StopConsuming was called.
	StopRequested StopReason = "requested"
	// StopSignal means the context given to Consume ended, as it does when
	// kafka:consume receives SIGINT or SIGTERM.
	StopSignal StopReason = "signal"
	// StopRestart means kafka:restart-consumers asked the consumer to restart.
	StopRestart StopReason = "restart"
	// StopEmpty means there were no messages left, with StopWhenEmpty.
	StopEmpty StopReason = "empty"
	// StopMessageLimit means the consumer handled the number of messages
	// given to StopAfterMessages.
	StopMessageLimit StopReason = "message-limit"
	// StopTimeLimit means the consumer ran for the time given to StopAfter.
	StopTimeLimit StopReason = "time-limit"
	// StopFailed means consuming failed, for instance on a failed message.
	StopFailed StopReason = "failed"
)

// StoppedOnFailureError is returned by [Consumer.Consume] when a message
// fails without a dead letter queue, and the consumer doesn't skip failed
// messages. The offset of the message isn't committed, so it is consumed
// again once a consumer resumes from its partition.
type StoppedOnFailureError struct {
	Message *ConsumerMessage
	Err     error
}

func (e *StoppedOnFailureError) Error() string {
	return fmt.Sprintf("kafka: the consumer stopped on the message at offset %d of %s [%d], which failed: %v", e.Message.Offset, e.Message.Topic, e.Message.Partition, e.Err)
}

func (e *StoppedOnFailureError) Unwrap() error { return e.Err }

// PanicError is the error of a handler, middleware or callback that
// panicked.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("kafka: panic: %v", e.Value)
}

// DLQHeaders is implemented by errors that add headers to the messages they
// send to the dead letter queue, such as the id of a record that was missing.
type DLQHeaders interface {
	DLQHeaders() map[string]string
}

// Consumer reads messages from Kafka and passes them to its handler. Create
// one with [ConsumerBuilder.Build], and start it with Consume. Handlers and
// middleware receive the consumer, to commit offsets, pause partitions or
// stop consuming.
type Consumer struct {
	config *consumerConfig
	kafka  *Kafka

	mu         sync.Mutex
	client     *ckafka.Consumer
	dlq        *ckafka.Producer
	committer  Committer
	stopReason StopReason
	eof        map[TopicPartition]bool

	stopRequested atomic.Bool
	consumed      atomic.Int64
	faked         bool

	// stopping is the context given to Consume. When it ends, the consumer
	// stops once the current message is handled, and stops waiting between
	// retries.
	stopping context.Context
	// outcome is what happened to the message being handled, and failure
	// why it failed, for observe.
	outcome outcome
	failure error
	// observe is told about each message once it is handled, so kafka:consume
	// can print it.
	observe func(message *ConsumerMessage, outcome outcome, took time.Duration, err error)
}

// outcome is what happened to a message a consumer read.
type outcome string

// The outcomes of a message.
const (
	// consumed means the handler handled the message.
	consumed outcome = "consumed"
	// sentToDLQ means the message failed, and was sent to the dead letter
	// queue.
	sentToDLQ outcome = "sent to the dead letter queue"
	// skipped means the message failed, and was skipped.
	skipped outcome = "skipped"
	// failed means the message failed, and stopped the consumer.
	failed outcome = "failed"
)

func newConsumer(cfg *consumerConfig, k *Kafka) *Consumer {
	return &Consumer{config: cfg, kafka: k}
}

// Name returns the name of the consumer, which identifies it in events and
// when restarting it.
func (c *Consumer) Name() string { return c.config.name }

// ConnectionName returns the name of the connection the consumer reads from.
func (c *Consumer) ConnectionName() string { return c.config.connection }

// GroupID returns the consumer group of the consumer.
func (c *Consumer) GroupID() string { return c.config.groupID }

// Topics returns the topics the consumer subscribes to.
func (c *Consumer) Topics() []string { return slices.Clone(c.config.topics) }

// DLQ returns the dead letter queue of the consumer, or "" without one.
func (c *Consumer) DLQ() string { return c.config.dlq }

// ConsumedMessagesCount returns how many messages the consumer read since
// [Consumer.Consume] was last called.
func (c *Consumer) ConsumedMessagesCount() int { return int(c.consumed.Load()) }

// Client returns the confluent-kafka-go consumer while the consumer consumes,
// for what this package doesn't cover, or nil.
func (c *Consumer) Client() *ckafka.Consumer {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.client
}

// StopConsuming stops the consumer once the current message is handled.
func (c *Consumer) StopConsuming() {
	c.requestStop(StopRequested)
}

// CancelStopConsume cancels a request to stop consuming.
func (c *Consumer) CancelStopConsume() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.stopRequested.Store(false)
	c.stopReason = ""
}

// requestStop stops the consumer once the current message is handled,
// keeping the first reason to stop.
func (c *Consumer) requestStop(reason StopReason) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.stopRequested.Store(true)
	if c.stopReason == "" {
		c.stopReason = reason
	}
}

// Consume reads messages and handles them until the consumer stops: when
// StopConsuming is called, when a limit given to the builder is reached, when
// ctx ends, or when a message fails without a dead letter queue or skipping,
// which returns a [*StoppedOnFailureError]. Closing the consumer when it
// returns commits the stored offsets and leaves the consumer group.
//
// The message being handled when ctx ends is handled to the end, as queue
// workers finish their running jobs: the handler receives a context that
// carries ctx's values but doesn't end with it.
func (c *Consumer) Consume(ctx context.Context) (err error) {
	c.CancelStopConsume()
	c.consumed.Store(0)
	c.stopping = ctx
	stopListening := context.AfterFunc(ctx, func() { c.requestStop(StopSignal) })
	defer stopListening()
	ctx = context.WithoutCancel(ctx)
	dispatch(ctx, ConsumerStarting{Consumer: c})

	defer func() {
		c.close(ctx)

		reason := c.reason()
		if err != nil {
			reason = StopFailed
		}
		dispatch(ctx, ConsumerStopped{Consumer: c, Reason: reason, Err: err})
	}()

	if messages, ok := c.kafka.fakeMessages(); ok {
		return c.consumeFake(ctx, messages)
	}
	if err := c.open(ctx); err != nil {
		return err
	}

	started := time.Now()
	restart := c.restartChecker(ctx)
	for {
		for _, callback := range c.config.before {
			callback(ctx, c)
		}
		if err := c.poll(ctx); err != nil {
			return err
		}
		for _, callback := range c.config.after {
			callback(ctx, c)
		}
		restart(ctx)

		if c.messageLimitReached() || c.timeLimitReached(started) || c.stopRequested.Load() {
			break
		}
	}

	c.stopped(ctx, started)

	return nil
}

// stopped records why the consumer stopped, and calls the stop callback.
func (c *Consumer) stopped(ctx context.Context, started time.Time) {
	switch {
	case c.messageLimitReached():
		c.requestStop(StopMessageLimit)
	case c.timeLimitReached(started):
		c.requestStop(StopTimeLimit)
	}

	if c.config.onStop != nil {
		c.config.onStop(ctx, c)
	}
}

func (c *Consumer) reason() StopReason {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.stopReason
}

func (c *Consumer) messageLimitReached() bool {
	return c.config.maxMessages > 0 && c.consumed.Load() >= int64(c.config.maxMessages)
}

func (c *Consumer) timeLimitReached(started time.Time) bool {
	return c.config.maxTime > 0 && time.Since(started) >= c.config.maxTime
}

// open creates the librdkafka consumer, and subscribes to the topics or
// assigns the partitions.
func (c *Consumer) open(ctx context.Context) error {
	configMap := c.config.configMap()
	client, err := ckafka.NewConsumer(&configMap)
	if err != nil {
		return fmt.Errorf("kafka: creating the consumer %s: %w", c.config.name, err)
	}

	c.mu.Lock()
	c.client = client
	c.eof = map[TopicPartition]bool{}
	c.mu.Unlock()

	if c.config.onLog != nil {
		go handleLogs(context.WithoutCancel(ctx), client.Logs(), c.config.onLog)
	}

	// The producer is only needed to send failed messages to the dead letter
	// queue, and opens connections and threads of its own, so it is only
	// created when there is a dead letter queue.
	if c.config.dlq != "" {
		options := c.config.conn.producerOptions()
		// Failed messages are published outside of any transaction.
		delete(options, "transactional.id")
		dlqConfig := toConfigMap(options)
		dlq, err := ckafka.NewProducer(&dlqConfig)
		if err != nil {
			return fmt.Errorf("kafka: creating the dead letter queue producer of the consumer %s: %w", c.config.name, err)
		}
		go discardEvents(dlq)
		c.mu.Lock()
		c.dlq = dlq
		c.mu.Unlock()
	}

	c.committer = &defaultCommitter{client: client}
	if c.config.committer != nil {
		c.committer = c.config.committer(client)
	}

	if len(c.config.partitions) > 0 {
		if err := client.Assign(toKafkaPartitions(c.config.partitions)); err != nil {
			return fmt.Errorf("kafka: assigning the partitions of the consumer %s: %w", c.config.name, err)
		}

		return nil
	}
	if err := client.SubscribeTopics(c.config.topics, c.rebalance(ctx)); err != nil {
		return fmt.Errorf("kafka: subscribing the consumer %s to %v: %w", c.config.name, c.config.topics, err)
	}

	return nil
}

// close closes the librdkafka consumer, which commits the stored offsets and
// leaves the consumer group, so its partitions are reassigned right away. It
// runs while an error may be returned, so its own error is reported instead.
func (c *Consumer) close(ctx context.Context) {
	c.mu.Lock()
	client, dlq := c.client, c.dlq
	c.client, c.dlq, c.committer = nil, nil, nil
	c.mu.Unlock()

	if client != nil {
		if err := client.Close(); err != nil {
			laravel.Report(ctx, fmt.Errorf("kafka: closing the consumer %s: %w", c.config.name, err))
		}
	}
	if dlq != nil {
		dlq.Close()
	}
}

// poll reads the next event of the consumer and handles it.
func (c *Consumer) poll(ctx context.Context) error {
	switch e := c.client.Poll(int(c.config.timeout.Milliseconds())).(type) {
	case nil:
		// Joining the consumer group, or fetching from a partition, may take
		// longer than the timeout, so a timeout only means there are no
		// messages left once every assigned partition was read to its end.
		if c.config.stopWhenEmpty && c.drained() {
			c.requestStop(StopEmpty)
		}
	case *ckafka.Message:
		if e.TopicPartition.Error != nil {
			reportError(ctx, c.config.onError, KafkaErrorOccurred{Err: e.TopicPartition.Error, Connection: c.config.connection, Consumer: c})

			return nil
		}
		c.mu.Lock()
		delete(c.eof, TopicPartition{Topic: topicOf(e.TopicPartition), Partition: e.TopicPartition.Partition})
		c.mu.Unlock()
		c.consumed.Add(1)

		return c.execute(ctx, e)
	case ckafka.PartitionEOF:
		if c.config.stopWhenEmpty && c.allPartitionsAtEOF(ckafka.TopicPartition(e)) {
			c.requestStop(StopEmpty)
		}
	case ckafka.Error:
		reportError(ctx, c.config.onError, KafkaErrorOccurred{Err: e, Connection: c.config.connection, Consumer: c})
		if e.IsFatal() {
			return fmt.Errorf("kafka: the consumer %s failed: %w", c.config.name, e)
		}
	case *ckafka.Stats:
		reportStatistics(ctx, c.config.onStatistics, StatisticsReported{Connection: c.config.connection, Consumer: c}, e.String())
	case ckafka.OffsetsCommitted:
		c.offsetsCommitted(ctx, fromKafkaPartitions(e.Offsets), e.Error)
	}

	return nil
}

// allPartitionsAtEOF marks partition as drained, and reports whether every
// assigned partition is.
func (c *Consumer) allPartitionsAtEOF(partition ckafka.TopicPartition) bool {
	assigned := c.AssignedPartitions()

	c.mu.Lock()
	defer c.mu.Unlock()

	c.eof[TopicPartition{Topic: topicOf(partition), Partition: partition.Partition}] = true
	for _, p := range assigned {
		if !c.eof[TopicPartition{Topic: p.Topic, Partition: p.Partition}] {
			return false
		}
	}

	return true
}

// drained reports whether the consumer has partitions assigned, and read
// every one of them up to its high watermark.
func (c *Consumer) drained() bool {
	assigned := c.AssignedPartitions()
	if len(assigned) == 0 {
		return false
	}
	positions, err := c.client.Position(toKafkaPartitions(assigned))
	if err != nil {
		return false
	}
	for _, position := range positions {
		_, high, err := c.client.GetWatermarkOffsets(topicOf(position), position.Partition)
		if err != nil || position.Offset < 0 || high < 0 || int64(position.Offset) < high {
			return false
		}
	}

	return true
}

// offsetsCommitted handles the result of a commit librdkafka made.
func (c *Consumer) offsetsCommitted(ctx context.Context, offsets []TopicPartition, err error) {
	if c.config.onOffsetCommit != nil {
		c.config.onOffsetCommit(ctx, offsets, err)
	}

	switch {
	case err == nil:
		dispatch(ctx, OffsetsCommitted{Consumer: c, Offsets: offsets})
	case errorCode(err) == ckafka.ErrNoOffset:
		// There was nothing to commit, as no message was handled since the
		// last commit.
	default:
		dispatch(ctx, OffsetCommitFailed{Consumer: c, Offsets: offsets, Err: err})
	}
}

// rebalance returns the rebalance callback of the consumer. Unless OnRebalance
// replaces it, the assigned partitions get their offsets resolved, and with
// cooperative rebalancing, partitions are added to and removed from the
// assignment, instead of replacing it.
func (c *Consumer) rebalance(ctx context.Context) ckafka.RebalanceCb {
	return func(client *ckafka.Consumer, event ckafka.Event) (err error) {
		// A callback that panics is reported, and librdkafka assigns the
		// partitions itself, instead of the panic ending the process.
		defer func() {
			if r := recover(); r != nil {
				err = &PanicError{Value: r, Stack: debug.Stack()}
				laravel.Report(ctx, fmt.Errorf("kafka: a rebalance callback of the consumer %s panicked: %w", c.config.name, err))
			}
		}()

		cooperative := c.config.usesCooperativeRebalancing()

		switch e := event.(type) {
		case ckafka.AssignedPartitions:
			partitions := fromKafkaPartitions(e.Partitions)
			if c.config.onRebalance != nil {
				if err := c.config.onRebalance(ctx, client, event); err != nil {
					return err
				}
			} else {
				if c.config.resolveOffsets != nil {
					resolved, err := c.config.resolveOffsets(ctx, partitions)
					if err != nil {
						laravel.Report(ctx, fmt.Errorf("kafka: resolving the offsets of the consumer %s: %w", c.config.name, err))
					} else {
						partitions = resolved
					}
				}
				var err error
				if cooperative {
					err = client.IncrementalAssign(toKafkaPartitions(partitions))
				} else {
					err = client.Assign(toKafkaPartitions(partitions))
				}
				if err != nil {
					return err
				}
				if c.config.onAssigned != nil {
					c.config.onAssigned(ctx, partitions, c)
				}
			}
			dispatch(ctx, PartitionsAssigned{Consumer: c, Partitions: partitions})
		case ckafka.RevokedPartitions:
			partitions := fromKafkaPartitions(e.Partitions)
			if c.config.onRebalance != nil {
				if err := c.config.onRebalance(ctx, client, event); err != nil {
					return err
				}
			} else {
				if c.config.onRevoked != nil {
					c.config.onRevoked(ctx, partitions, c)
				}
				var err error
				if cooperative {
					err = client.IncrementalUnassign(e.Partitions)
				} else {
					err = client.Unassign()
				}
				if err != nil {
					return err
				}
			}
			c.mu.Lock()
			for _, p := range partitions {
				delete(c.eof, TopicPartition{Topic: p.Topic, Partition: p.Partition})
			}
			c.mu.Unlock()
			dispatch(ctx, PartitionsRevoked{Consumer: c, Partitions: partitions})
		}

		return nil
	}
}

// execute handles a message read from Kafka, then stores its offset.
func (c *Consumer) execute(ctx context.Context, record *ckafka.Message) error {
	if err := c.handle(ctx, c.consumerMessage(record), record); err != nil {
		return err
	}

	// Messages published while handling the message are only queued. Flushing
	// them before the offset is stored makes sure they are delivered before
	// the message is committed, so they aren't lost if the consumer crashes
	// in between.
	if err := c.kafka.flush(ctx); err != nil {
		return err
	}

	return c.storeOffset(record)
}

// handle deserializes a message and passes it to the handler, reporting what
// happened to it to observe. A message given to the fake, which has no
// record, is only deserialized when it has a payload and no body.
func (c *Consumer) handle(ctx context.Context, message *ConsumerMessage, record *ckafka.Message) error {
	started := time.Now()
	c.outcome, c.failure = "", nil
	dispatch(ctx, StartedConsumingMessage{Message: message, Consumer: c})

	var err error
	if record != nil || (message.Body == nil && len(message.Payload) > 0) {
		message.Body, err = c.config.deserializer.Deserialize(ctx, message)
	}
	if err != nil {
		// A message that can't be deserialized fails without reaching the
		// handler.
		err = c.handleFailed(ctx, message, message.Headers, err, record)
	} else {
		err = c.process(ctx, message, record)
	}

	if c.observe != nil && c.outcome != "" {
		c.observe(message, c.outcome, time.Since(started), c.failure)
	}

	return err
}

// consumerMessage builds the message given to the handler, with an id, from
// a message read from Kafka.
func (c *Consumer) consumerMessage(record *ckafka.Message) *ConsumerMessage {
	headers := headerMap(record.Headers)
	if _, ok := headers[c.config.idKey]; !ok {
		headers[c.config.idKey] = uuid.NewString()
	}

	return &ConsumerMessage{
		Topic:     topicOf(record.TopicPartition),
		Partition: record.TopicPartition.Partition,
		Offset:    int64(record.TopicPartition.Offset),
		Timestamp: record.Timestamp,
		Key:       string(record.Key),
		Headers:   headers,
		Payload:   record.Value,
		Attempts:  1,
		idKey:     c.config.idKey,
	}
}

// process passes a message to the handler, through the middleware, calling it
// again while it fails and has retries left. Retries stop early when the
// consumer is asked to stop, or when the error doesn't match the retry
// condition.
func (c *Consumer) process(ctx context.Context, message *ConsumerMessage, record *ckafka.Message) error {
	pipeline := c.pipeline()

	for attempt := 1; ; attempt++ {
		handled := message.withAttempts(attempt)
		err := call(ctx, pipeline, handled)
		if err == nil {
			c.outcome = consumed
			dispatch(ctx, MessageConsumed{Message: handled, Consumer: c})

			return nil
		}

		retry := attempt <= c.config.retries &&
			!c.stopRequested.Load() &&
			(c.config.retryWhen == nil || c.config.retryWhen(err))
		if !retry {
			return c.handleFailed(ctx, handled, message.Headers, err, record)
		}

		slog.WarnContext(ctx, "Retrying a Kafka message.", "consumer", c.config.name, "topic", handled.Topic, "partition", handled.Partition, "offset", handled.Offset, "attempt", attempt, "error", err)
		dispatch(ctx, RetryingMessage{Message: handled, Err: err, Consumer: c})
		if sleep(c.stopping, c.config.backoffBefore(attempt)) != nil {
			return c.handleFailed(ctx, handled, message.Headers, err, record)
		}
	}
}

// pipeline returns the handler wrapped in the middleware, so the first
// middleware runs first.
func (c *Consumer) pipeline() Next {
	next := Next(func(ctx context.Context, message *ConsumerMessage) error {
		return c.config.handler.Handle(ctx, message, c)
	})
	for _, middleware := range slices.Backward(c.config.middleware) {
		inner := next
		next = func(ctx context.Context, message *ConsumerMessage) error {
			return middleware(ctx, message, inner)
		}
	}

	return next
}

// call runs the pipeline, turning a panic into a [*PanicError].
func call(ctx context.Context, pipeline Next, message *ConsumerMessage) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Value: r, Stack: debug.Stack()}
		}
	}()

	return pipeline(ctx, message)
}

// handleFailed handles a message that failed once its retries are used: it
// is sent to the dead letter queue, with the headers it was read with, before
// middleware changed them, skipped, or stops the consumer. The failure
// callback can't change what happens to the message, so its error or panic
// is reported instead of stopping the consumer.
func (c *Consumer) handleFailed(ctx context.Context, message *ConsumerMessage, headers map[string]string, err error, record *ckafka.Message) error {
	c.failure = err
	laravel.Report(ctx, fmt.Errorf("kafka: the consumer %s failed to handle the message at offset %d of %s [%d]: %w", c.config.name, message.Offset, message.Topic, message.Partition, err))
	dispatch(ctx, MessageFailed{Message: message, Err: err, Consumer: c})
	c.notifyFailure(ctx, message, err)

	switch {
	case c.config.dlq != "":
		c.outcome = sentToDLQ

		return c.sendToDLQ(ctx, message, headers, err, record)
	case c.config.skipFailed != nil && c.config.skipFailed(err):
		c.outcome = skipped
		dispatch(ctx, MessageSkipped{Message: message, Err: err, Consumer: c})

		return nil
	default:
		c.outcome = failed

		return &StoppedOnFailureError{Message: message, Err: err}
	}
}

func (c *Consumer) notifyFailure(ctx context.Context, message *ConsumerMessage, err error) {
	if c.config.onMessageFailed == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			laravel.Report(ctx, &PanicError{Value: r, Stack: debug.Stack()})
		}
	}()

	if err := c.config.onMessageFailed(ctx, message, err); err != nil {
		laravel.Report(ctx, err)
	}
}

// sendToDLQ sends a failed message to the dead letter queue, with its
// original payload, key and headers, and headers describing the error. It
// waits for the delivery, so the offset of the message is only stored once
// the dead letter queue has it.
func (c *Consumer) sendToDLQ(ctx context.Context, message *ConsumerMessage, headers map[string]string, failure error, record *ckafka.Message) error {
	headers = maps.Clone(headers)
	headers["kafka_throwable_message"] = failure.Error()
	headers["kafka_throwable_code"] = strconv.Itoa(int(errorCode(failure)))
	headers["kafka_throwable_class_name"] = fmt.Sprintf("%T", rootCause(failure))
	var extra DLQHeaders
	if errors.As(failure, &extra) {
		for name, value := range extra.DLQHeaders() {
			if name != "" {
				headers[name] = value
			}
		}
	}

	payload, key := fakePayload(message), []byte(message.Key)
	if record != nil {
		payload, key = record.Value, record.Key
	}

	if !c.faked {
		topic := c.config.dlq
		delivery := make(chan ckafka.Event, 1)
		err := c.dlq.Produce(&ckafka.Message{
			TopicPartition: ckafka.TopicPartition{Topic: &topic, Partition: ckafka.PartitionAny},
			Value:          payload,
			Key:            key,
			Headers:        kafkaHeaders(headers),
		}, delivery)
		if err == nil {
			select {
			case event := <-delivery:
				if report, ok := event.(*ckafka.Message); ok {
					err = report.TopicPartition.Error
				}
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
		if err != nil {
			return fmt.Errorf("kafka: sending the message at offset %d of %s [%d] to the dead letter queue %s: %w", message.Offset, message.Topic, message.Partition, c.config.dlq, err)
		}
	}

	dispatch(ctx, MessageSentToDLQ{
		Message:  message,
		Err:      failure,
		Topic:    c.config.dlq,
		Payload:  payload,
		Key:      string(key),
		Headers:  headers,
		Consumer: c,
	})

	return nil
}

// rootCause returns the error that err wraps, through every layer, such as
// the error a handler wrapped with fmt.Errorf.
func rootCause(err error) error {
	for {
		next := errors.Unwrap(err)
		if next == nil {
			return err
		}
		err = next
	}
}

// storeOffset stores the offset of a handled message, which librdkafka
// commits in the background every auto.commit.interval.ms, and when the
// consumer is closed.
func (c *Consumer) storeOffset(record *ckafka.Message) error {
	if !c.config.autoCommit {
		return nil
	}
	_, err := c.client.StoreMessage(record)
	// The partition was revoked while the message was handled. Its new owner
	// resumes from the last committed offset, so there is nothing to store.
	if err != nil && errorCode(err) != ckafka.ErrState {
		return fmt.Errorf("kafka: storing the offset of the message at offset %d of %s [%d]: %w", record.TopicPartition.Offset, topicOf(record.TopicPartition), record.TopicPartition.Partition, err)
	}

	return nil
}

// Commit commits the offsets of the current assignment, once the messages
// queued on the application's producers are delivered.
func (c *Consumer) Commit(ctx context.Context) error {
	return c.commit(ctx, nil)
}

// CommitMessage commits the offset right after message, the next message the
// consumer group reads from its partition.
func (c *Consumer) CommitMessage(ctx context.Context, message *ConsumerMessage) error {
	return c.commit(ctx, []TopicPartition{{Topic: message.Topic, Partition: message.Partition, Offset: message.Offset + 1}})
}

// CommitOffsets commits the given offsets.
func (c *Consumer) CommitOffsets(ctx context.Context, offsets []TopicPartition) error {
	return c.commit(ctx, offsets)
}

func (c *Consumer) commit(ctx context.Context, offsets []TopicPartition) error {
	if c.faked {
		return nil
	}

	c.mu.Lock()
	committer := c.committer
	c.mu.Unlock()
	if committer == nil {
		return errors.New("kafka: offsets can only be committed while the consumer consumes")
	}
	if err := c.kafka.flush(ctx); err != nil {
		return err
	}

	err := committer.Commit(ctx, offsets)
	if errorCode(err) == ckafka.ErrNoOffset {
		return nil
	}

	return err
}

// AssignedPartitions returns the partitions assigned to the consumer, which
// are none once it stopped consuming.
func (c *Consumer) AssignedPartitions() []TopicPartition {
	client := c.Client()
	if client == nil {
		return nil
	}
	partitions, err := client.Assignment()
	if err != nil {
		return nil
	}

	return fromKafkaPartitions(partitions)
}

// Pause stops reading from the given partitions, or from every assigned
// partition when none are given, until they are resumed. Partitions are
// resumed when they are revoked.
func (c *Consumer) Pause(partitions ...TopicPartition) error {
	return c.pauseOrResume(partitions, (*ckafka.Consumer).Pause)
}

// Resume reads again from the given paused partitions, or from every
// assigned partition when none are given.
func (c *Consumer) Resume(partitions ...TopicPartition) error {
	return c.pauseOrResume(partitions, (*ckafka.Consumer).Resume)
}

func (c *Consumer) pauseOrResume(partitions []TopicPartition, change func(client *ckafka.Consumer, partitions []ckafka.TopicPartition) error) error {
	if c.faked {
		return nil
	}
	client := c.Client()
	if client == nil {
		return errors.New("kafka: partitions can only be paused or resumed while the consumer consumes")
	}
	if len(partitions) == 0 {
		partitions = c.AssignedPartitions()
	}

	return change(client, toKafkaPartitions(partitions))
}

// defaultCommitter commits offsets with the librdkafka consumer.
type defaultCommitter struct {
	client *ckafka.Consumer
}

func (d *defaultCommitter) Commit(_ context.Context, offsets []TopicPartition) error {
	var err error
	if len(offsets) == 0 {
		_, err = d.client.Commit()
	} else {
		_, err = d.client.CommitOffsets(toKafkaPartitions(offsets))
	}

	return err
}

func toKafkaPartitions(partitions []TopicPartition) []ckafka.TopicPartition {
	result := make([]ckafka.TopicPartition, len(partitions))
	for i, p := range partitions {
		topic := p.Topic
		result[i] = ckafka.TopicPartition{Topic: &topic, Partition: p.Partition, Offset: ckafka.Offset(p.Offset)}
	}

	return result
}

func fromKafkaPartitions(partitions []ckafka.TopicPartition) []TopicPartition {
	result := make([]TopicPartition, len(partitions))
	for i, p := range partitions {
		result[i] = TopicPartition{Topic: topicOf(p), Partition: p.Partition, Offset: int64(p.Offset)}
	}

	return result
}

func kafkaHeaders(headers map[string]string) []ckafka.Header {
	result := make([]ckafka.Header, 0, len(headers))
	for _, name := range slices.Sorted(maps.Keys(headers)) {
		result = append(result, ckafka.Header{Key: name, Value: []byte(headers[name])})
	}

	return result
}

// discardEvents drains the events of a producer whose deliveries are waited
// for one by one.
func discardEvents(producer *ckafka.Producer) {
	for range producer.Events() {
	}
}
