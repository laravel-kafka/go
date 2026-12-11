package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// Handler handles the messages a consumer reads. Pass a function to
// [ConsumerBuilder.WithHandlerFunc], or a type implementing Handler to
// [ConsumerBuilder.WithHandler].
type Handler interface {
	Handle(ctx context.Context, message *ConsumerMessage, consumer *Consumer) error
}

// HandlerFunc adapts a function to a [Handler].
type HandlerFunc func(ctx context.Context, message *ConsumerMessage, consumer *Consumer) error

// Handle calls f.
func (f HandlerFunc) Handle(ctx context.Context, message *ConsumerMessage, consumer *Consumer) error {
	return f(ctx, message, consumer)
}

// Next passes a message to the next middleware, or to the handler after the
// last one.
type Next func(ctx context.Context, message *ConsumerMessage) error

// Middleware wraps the handling of each message. Middleware run in the order
// they are added, before the handler:
//
//	func LogOffsets(ctx context.Context, message *kafka.ConsumerMessage, next kafka.Next) error {
//		slog.InfoContext(ctx, "Handling a message.", "offset", message.Offset)
//
//		return next(ctx, message)
//	}
type Middleware func(ctx context.Context, message *ConsumerMessage, next Next) error

// RebalanceStrategy is how a consumer group shares the partitions of its
// topics between its consumers.
type RebalanceStrategy string

// The rebalance strategies of librdkafka.
const (
	Range             RebalanceStrategy = "range"
	RoundRobin        RebalanceStrategy = "roundrobin"
	CooperativeSticky RebalanceStrategy = "cooperative-sticky"
)

// TopicPartition is a partition of a topic, with an offset when it is
// assigned or committed.
type TopicPartition struct {
	Topic     string
	Partition int32
	Offset    int64
}

// The logical offsets librdkafka understands.
const (
	// OffsetBeginning is the first message of a partition.
	OffsetBeginning = int64(ckafka.OffsetBeginning)
	// OffsetEnd is the next message published to a partition.
	OffsetEnd = int64(ckafka.OffsetEnd)
	// OffsetStored is the offset the consumer group committed, or the one
	// auto.offset.reset chooses without one.
	OffsetStored = int64(ckafka.OffsetStored)
)

// Partition returns a partition of a topic, read from the offset its consumer
// group committed. Change where it is read from with At.
func Partition(topic string, partition int32) TopicPartition {
	return TopicPartition{Topic: topic, Partition: partition, Offset: OffsetStored}
}

// At returns a copy of p read from the given offset, such as 0 or
// [OffsetBeginning].
func (p TopicPartition) At(offset int64) TopicPartition {
	p.Offset = offset

	return p
}

// Committer commits the offsets of a consumer that commits manually. Replace
// the default one with [ConsumerBuilder.CreateCommitterUsing].
type Committer interface {
	// Commit commits the given offsets, or the offsets of the current
	// assignment when there are none.
	Commit(ctx context.Context, offsets []TopicPartition) error
}

// ConsumerBuilder configures a consumer. Start one with [NewConsumer] or
// [Connection.Consumer], and create the consumer with Build. Its changes
// apply in order when the consumer is built, after the connection's settings
// and those of [Config.ConfigureConsumers].
type ConsumerBuilder struct {
	connection string
	changes    []func(cfg *consumerConfig)
}

// NewConsumer starts a consumer of the given topics on the default
// connection:
//
//	consumer, err := kafka.NewConsumer("orders").
//		WithGroupID("orders").
//		WithHandlerFunc(func(ctx context.Context, message *kafka.ConsumerMessage, consumer *kafka.Consumer) error {
//			return orders.Store(ctx, message.Body)
//		}).
//		Build(ctx)
func NewConsumer(topics ...string) *ConsumerBuilder {
	return Use("").Consumer(topics...)
}

// Consumer starts a consumer of the given topics on this connection.
func (c *Connection) Consumer(topics ...string) *ConsumerBuilder {
	return (&ConsumerBuilder{connection: c.name}).Subscribe(topics...)
}

// WithName names the consumer, which identifies it in events and when
// restarting it. It is named after its topics unless set.
func (b *ConsumerBuilder) WithName(name string) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.name = name })
}

// Subscribe adds topics to consume. A topic starting with ^ is a regular
// expression, subscribing to every topic it matches.
func (b *ConsumerBuilder) Subscribe(topics ...string) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) {
		for _, topic := range topics {
			if !slices.Contains(cfg.topics, topic) {
				cfg.topics = append(cfg.topics, topic)
			}
		}
	})
}

// WithBrokers sets the brokers of the consumer, instead of the connection's.
func (b *ConsumerBuilder) WithBrokers(brokers string) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.brokers = brokers })
}

// WithGroupID sets the consumer group, instead of the connection's.
func (b *ConsumerBuilder) WithGroupID(groupID string) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.groupID = groupID })
}

// WithHandlerFunc sets the function that handles each message. It is
// shorthand for WithHandler(HandlerFunc(handler)).
func (b *ConsumerBuilder) WithHandlerFunc(handler func(ctx context.Context, message *ConsumerMessage, consumer *Consumer) error) *ConsumerBuilder {
	return b.WithHandler(HandlerFunc(handler))
}

// WithHandler sets the handler of each message.
func (b *ConsumerBuilder) WithHandler(handler Handler) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.handler = handler })
}

// WithDeserializer sets the deserializer of the messages, instead of the
// connection's.
func (b *ConsumerBuilder) WithDeserializer(deserializer Deserializer) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.deserializer = deserializer })
}

// CreateCommitterUsing registers the function that creates the committer of
// the consumer, used to commit offsets manually.
func (b *ConsumerBuilder) CreateCommitterUsing(committer func(client *ckafka.Consumer) Committer) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.committer = committer })
}

// StopAfterMessages stops consuming after handling the given number of
// messages, counted again on each call to [Consumer.Consume]. Build returns an
// error when the number is below 1.
func (b *ConsumerBuilder) StopAfterMessages(messages int) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) {
		if messages < 1 {
			cfg.invalid = append(cfg.invalid, fmt.Errorf("kafka: StopAfterMessages(%d): the consumer can only stop after at least 1 message", messages))
			return
		}
		cfg.maxMessages = messages
	})
}

// StopAfter stops consuming after the given time, counted again on each call
// to [Consumer.Consume]. Build returns an error when the time isn't positive.
func (b *ConsumerBuilder) StopAfter(d time.Duration) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) {
		if d <= 0 {
			cfg.invalid = append(cfg.invalid, fmt.Errorf("kafka: StopAfter(%v): the consumer can only stop after a positive time", d))
			return
		}
		cfg.maxTime = d
	})
}

// StopWhenEmpty stops consuming once there are no messages left in the
// assigned partitions.
func (b *ConsumerBuilder) StopWhenEmpty() *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.stopWhenEmpty = true })
}

// WithDLQ sends the messages that fail to a dead letter queue, named after
// the first topic followed by "-dlq".
func (b *ConsumerBuilder) WithDLQ() *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.dlq, cfg.defaultDLQ = "", true })
}

// WithDLQTopic sends the messages that fail to the given dead letter queue.
// Build returns an error when the topic is blank: call WithDLQ to name the
// dead letter queue after the first topic.
func (b *ConsumerBuilder) WithDLQTopic(topic string) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) {
		if strings.TrimSpace(topic) == "" {
			cfg.invalid = append(cfg.invalid, fmt.Errorf("kafka: WithDLQTopic(%q): the dead letter queue topic can't be blank: call WithDLQ to name it after the first topic", topic))
			return
		}
		cfg.dlq, cfg.defaultDLQ = topic, false
	})
}

// WithSASL authenticates the consumer with the given credentials, instead of
// the connection's. The SASL protocol keeps the encryption of the
// connection's protocol, unless WithSecurityProtocol sets another one.
func (b *ConsumerBuilder) WithSASL(username, password, mechanism string) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) {
		cfg.sasl = &SASL{Mechanism: mechanism, Username: username, Password: password}
	})
}

// WithSecurityProtocol sets the security protocol of the consumer, instead of
// the connection's.
func (b *ConsumerBuilder) WithSecurityProtocol(protocol string) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.securityProtocol = protocol })
}

// WithMiddleware adds a middleware the messages go through before the
// handler. Middleware run in the order they are added.
func (b *ConsumerBuilder) WithMiddleware(middleware ...Middleware) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.middleware = append(cfg.middleware, middleware...) })
}

// WithAutoCommit sets whether the offset of each message is stored once it
// is handled and committed in the background by librdkafka, instead of the
// connection's setting. Without auto commit,
// the handler commits offsets with [Consumer.Commit] and its variants.
func (b *ConsumerBuilder) WithAutoCommit(autoCommit bool) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.autoCommit = autoCommit })
}

// WithRebalanceStrategy sets how the consumer group shares partitions.
func (b *ConsumerBuilder) WithRebalanceStrategy(strategy RebalanceStrategy) *ConsumerBuilder {
	return b.WithOption("partition.assignment.strategy", string(strategy))
}

// WithOptions sets librdkafka options of the consumer.
func (b *ConsumerBuilder) WithOptions(options map[string]any) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { maps.Copy(cfg.options, options) })
}

// WithOption sets a librdkafka option of the consumer.
func (b *ConsumerBuilder) WithOption(name string, value any) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.options[name] = value })
}

// SkipFailedMessages skips the messages that fail when there is no dead
// letter queue, storing their offsets. Without it, a failed message stops the
// consumer, leaving its offset uncommitted, so it is consumed again once a
// consumer resumes from its partition.
func (b *ConsumerBuilder) SkipFailedMessages() *ConsumerBuilder {
	return b.SkipFailedMessagesWhen(func(error) bool { return true })
}

// SkipFailedMessagesWhen skips the messages that fail with an error for which
// skip returns true, when there is no dead letter queue.
func (b *ConsumerBuilder) SkipFailedMessagesWhen(skip func(err error) bool) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.skipFailed = skip })
}

// RetryFailedMessages calls the handler of a failed message again, up to the
// given number of times, before handling it as failed. Each backoff is the
// time to wait before the next retry, and the last one repeats for the
// remaining retries.
func (b *ConsumerBuilder) RetryFailedMessages(times int, backoff ...time.Duration) *ConsumerBuilder {
	return b.RetryFailedMessagesWhen(times, nil, backoff...)
}

// RetryFailedMessagesWhen retries failed messages like RetryFailedMessages,
// only while when returns true for the error of the failed attempt.
func (b *ConsumerBuilder) RetryFailedMessagesWhen(times int, when func(err error) bool, backoff ...time.Duration) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) {
		cfg.retries, cfg.retryWhen, cfg.backoff = times, when, slices.Clone(backoff)
	})
}

// BeforeConsuming adds a function that runs before each iteration of the
// consume loop, whether it receives a message or not.
func (b *ConsumerBuilder) BeforeConsuming(callback func(ctx context.Context, consumer *Consumer)) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.before = append(cfg.before, callback) })
}

// AfterConsuming adds a function that runs after each iteration of the
// consume loop, whether it received a message or not.
func (b *ConsumerBuilder) AfterConsuming(callback func(ctx context.Context, consumer *Consumer)) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.after = append(cfg.after, callback) })
}

// AssignPartitions consumes the given partitions, from their offsets,
// instead of subscribing to the topics. The consumer doesn't join its
// consumer group, so the group doesn't share the partitions.
func (b *ConsumerBuilder) AssignPartitions(partitions ...TopicPartition) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.partitions = slices.Clone(partitions) })
}

// OnStopConsuming sets a function that runs when the consumer stops
// consuming without an error.
func (b *ConsumerBuilder) OnStopConsuming(callback func(ctx context.Context, consumer *Consumer)) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.onStop = callback })
}

// OnMessageFailed sets a function that is called when a message is handled
// as failed, once its retries are used, before it is sent to the dead letter
// queue, skipped, or stops the consumer. It can't change what happens to the
// message, so the error it returns is reported.
func (b *ConsumerBuilder) OnMessageFailed(callback func(ctx context.Context, message *ConsumerMessage, err error) error) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.onMessageFailed = callback })
}

// OnPartitionsAssigned sets a function that receives the partitions assigned
// to the consumer on every rebalance.
func (b *ConsumerBuilder) OnPartitionsAssigned(callback func(ctx context.Context, partitions []TopicPartition, consumer *Consumer)) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.onAssigned = callback })
}

// OnPartitionsRevoked sets a function that receives the partitions revoked
// from the consumer on every rebalance, before they are removed from its
// assignment, so offsets can still be committed.
func (b *ConsumerBuilder) OnPartitionsRevoked(callback func(ctx context.Context, partitions []TopicPartition, consumer *Consumer)) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.onRevoked = callback })
}

// ResolveOffsetsUsing sets a function that receives the partitions assigned
// to the consumer on every rebalance, and returns them with the offsets to
// read from.
func (b *ConsumerBuilder) ResolveOffsetsUsing(resolver func(ctx context.Context, partitions []TopicPartition) ([]TopicPartition, error)) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.resolveOffsets = resolver })
}

// OnRebalance replaces the default handling of rebalances with callback,
// which must assign and unassign the partitions itself. It can't be combined
// with OnPartitionsAssigned, OnPartitionsRevoked and ResolveOffsetsUsing.
func (b *ConsumerBuilder) OnRebalance(callback func(ctx context.Context, client *ckafka.Consumer, event ckafka.Event) error) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.onRebalance = callback })
}

// OnOffsetCommit sets a function that receives the result of each commit
// librdkafka makes.
func (b *ConsumerBuilder) OnOffsetCommit(callback func(ctx context.Context, offsets []TopicPartition, err error)) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.onOffsetCommit = callback })
}

// OnError sets a function that receives the errors librdkafka reports that
// aren't tied to a message, instead of the connection's. Without a callback,
// they are logged.
func (b *ConsumerBuilder) OnError(callback func(ctx context.Context, err error)) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.onError = callback })
}

// OnLog sets a function that receives the log lines of librdkafka, instead of
// the connection's.
func (b *ConsumerBuilder) OnLog(callback func(ctx context.Context, log LogEvent)) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.onLog = callback })
}

// OnStatistics sets a function that receives the statistics librdkafka emits
// every statistics.interval.ms, instead of the connection's.
func (b *ConsumerBuilder) OnStatistics(callback func(ctx context.Context, statistics string)) *ConsumerBuilder {
	return b.change(func(cfg *consumerConfig) { cfg.onStatistics = callback })
}

// When applies fn to the builder only when condition is true, keeping
// conditional configuration inline:
//
//	builder.When(debug, func(b *kafka.ConsumerBuilder) *kafka.ConsumerBuilder {
//		return b.WithOption("debug", "consumer")
//	})
func (b *ConsumerBuilder) When(condition bool, fn func(b *ConsumerBuilder) *ConsumerBuilder) *ConsumerBuilder {
	if !condition {
		return b
	}

	return fn(b)
}

func (b *ConsumerBuilder) change(change func(cfg *consumerConfig)) *ConsumerBuilder {
	b.changes = append(b.changes, change)

	return b
}

// consumerConfig is the configuration of a consumer once it is built.
type consumerConfig struct {
	connection       string
	conn             *ConnectionConfig
	idKey            string
	name             string
	topics           []string
	partitions       []TopicPartition
	brokers          string
	groupID          string
	securityProtocol string
	sasl             *SASL
	autoCommit       bool
	timeout          time.Duration
	options          map[string]any

	handler      Handler
	deserializer Deserializer
	committer    func(client *ckafka.Consumer) Committer
	middleware   []Middleware

	maxMessages   int           // 0 means no limit
	maxTime       time.Duration // 0 means no limit
	stopWhenEmpty bool

	// invalid holds the errors of the builder methods given invalid values,
	// returned by Build.
	invalid []error

	dlq        string
	defaultDLQ bool
	skipFailed func(err error) bool
	retries    int
	backoff    []time.Duration
	retryWhen  func(err error) bool

	before          []func(ctx context.Context, consumer *Consumer)
	after           []func(ctx context.Context, consumer *Consumer)
	onStop          func(ctx context.Context, consumer *Consumer)
	onMessageFailed func(ctx context.Context, message *ConsumerMessage, err error) error
	onAssigned      func(ctx context.Context, partitions []TopicPartition, consumer *Consumer)
	onRevoked       func(ctx context.Context, partitions []TopicPartition, consumer *Consumer)
	resolveOffsets  func(ctx context.Context, partitions []TopicPartition) ([]TopicPartition, error)
	onRebalance     func(ctx context.Context, client *ckafka.Consumer, event ckafka.Event) error
	onOffsetCommit  func(ctx context.Context, offsets []TopicPartition, err error)
	onError         func(ctx context.Context, err error)
	onLog           func(ctx context.Context, log LogEvent)
	onStatistics    func(ctx context.Context, statistics string)

	restartCheck time.Duration
}

// Build creates the consumer. It returns an error when the configuration is
// invalid, such as a dead letter queue without a topic to name it after.
func (b *ConsumerBuilder) Build(ctx context.Context) (*Consumer, error) {
	k := From(ctx)
	conn, err := k.connection(b.connection)
	if err != nil {
		return nil, err
	}

	cfg := &consumerConfig{
		connection:       conn.name,
		conn:             conn.config,
		idKey:            conn.idKey,
		brokers:          conn.config.Brokers,
		groupID:          conn.config.Consumer.GroupID,
		securityProtocol: conn.config.SecurityProtocol,
		sasl:             conn.config.SASL,
		autoCommit:       conn.config.Consumer.AutoCommit,
		timeout:          conn.config.Consumer.Timeout,
		options:          mergeOptions(conn.config.Options, conn.config.Consumer.Options),
		deserializer:     conn.config.Consumer.Deserializer,
		onError:          conn.config.OnError,
		onLog:            conn.config.OnLog,
		onStatistics:     conn.config.OnStatistics,
		restartCheck:     time.Second,
	}

	shared := &ConsumerBuilder{}
	shared.WithMiddleware(k.config.ConsumerMiddleware...)
	for _, configure := range k.config.ConfigureConsumers {
		configure(shared)
	}
	for _, change := range slices.Concat(shared.changes, b.changes) {
		change(cfg)
	}

	if err := cfg.resolve(); err != nil {
		return nil, err
	}

	return newConsumer(cfg, k), nil
}

// resolve fills in the defaults that depend on other settings, and checks
// the configuration.
func (cfg *consumerConfig) resolve() error {
	errs := slices.Clone(cfg.invalid)

	if cfg.handler == nil {
		cfg.handler = HandlerFunc(func(context.Context, *ConsumerMessage, *Consumer) error { return nil })
	}
	if cfg.deserializer == nil {
		cfg.deserializer = JSONDeserializer{}
	}
	if cfg.timeout <= 0 {
		cfg.timeout = 2 * time.Second
	}
	if cfg.name == "" {
		cfg.name = defaultConsumerName(cfg.topics, cfg.partitions)
	}
	if cfg.defaultDLQ {
		switch {
		case len(cfg.topics) > 0:
			cfg.dlq = cfg.topics[0] + "-dlq"
		case len(cfg.partitions) > 0:
			cfg.dlq = cfg.partitions[0].Topic + "-dlq"
		default:
			errs = append(errs, errors.New("kafka: the dead letter queue is named after the first topic, but the consumer has none: subscribe to a topic, or use WithDLQTopic"))
		}
	}
	if len(cfg.topics) == 0 && len(cfg.partitions) == 0 {
		errs = append(errs, errors.New("kafka: the consumer has no topics: pass them to NewConsumer, or call Subscribe or AssignPartitions"))
	}
	if cfg.retries < 0 || slices.ContainsFunc(cfg.backoff, func(d time.Duration) bool { return d < 0 }) {
		errs = append(errs, fmt.Errorf("kafka: the consumer retries failed messages %d times with a backoff of %v: neither can be negative", cfg.retries, cfg.backoff))
	}
	if cfg.onRebalance != nil && (cfg.onAssigned != nil || cfg.onRevoked != nil || cfg.resolveOffsets != nil) {
		errs = append(errs, errors.New("kafka: OnRebalance replaces the default partition assignment, so it can't be combined with OnPartitionsAssigned, OnPartitionsRevoked or ResolveOffsetsUsing"))
	}

	return errors.Join(errs...)
}

// defaultConsumerName names a consumer after its topics, or the topics of
// its partitions without any, separated by commas, as the PHP package does.
func defaultConsumerName(topics []string, partitions []TopicPartition) string {
	names := topics
	if len(names) == 0 {
		for _, partition := range partitions {
			names = append(names, partition.Topic)
		}
	}

	return strings.Join(slices.Compact(slices.Clone(names)), ",")
}

// configMap returns the librdkafka configuration of the consumer.
func (cfg *consumerConfig) configMap() ckafka.ConfigMap {
	conn := *cfg.conn
	conn.Brokers = cfg.brokers
	conn.SecurityProtocol = cfg.securityProtocol
	conn.SASL = cfg.sasl

	overrides := map[string]any{
		"group.id":           cfg.groupID,
		"enable.auto.commit": cfg.autoCommit,
	}
	// librdkafka stores the offset of each message as soon as it is read, and
	// commits it in the background even when the handler fails. With auto
	// commit, the consumer stores offsets itself, once each message is
	// handled or skipped.
	if cfg.autoCommit {
		overrides["enable.auto.offset.store"] = false
	}
	if cfg.stopWhenEmpty {
		overrides["enable.partition.eof"] = true
	}

	options := mergeOptions(conn.clientOptions(), cfg.options, conn.saslOptions(), overrides)
	for _, name := range producerOnlyOptions {
		delete(options, name)
	}

	configMap := toConfigMap(options)
	if cfg.onLog != nil {
		configMap["go.logs.channel.enable"] = true
	}

	return configMap
}

// usesCooperativeRebalancing reports whether the consumer group adds and
// removes partitions from the assignment, instead of replacing it.
func (cfg *consumerConfig) usesCooperativeRebalancing() bool {
	return optionString(cfg.options["partition.assignment.strategy"]) == string(CooperativeSticky)
}

// backoffBefore returns how long to wait before the given retry.
func (cfg *consumerConfig) backoffBefore(retry int) time.Duration {
	if len(cfg.backoff) == 0 {
		return 0
	}

	return cfg.backoff[min(retry, len(cfg.backoff))-1]
}
