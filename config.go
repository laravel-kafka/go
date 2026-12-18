package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"go.laravel.com/config"
	"go.laravel.com/str"
)

// Config is the package's settings. [New] reads them from the environment,
// with the same variables as the PHP package, and each function given to New
// may change them afterwards.
type Config struct {
	// Default names the connection used when none is given, such as by
	// [Publish] and [NewConsumer]. KAFKA_CONNECTION sets it, and it is
	// "default" unless set.
	Default string
	// Connections are the Kafka clusters the application talks to, by name.
	// The environment configures the "default" connection, and you may add
	// more in the functions given to [New].
	Connections map[string]ConnectionConfig
	// MessageIDKey is the header holding the id of each message.
	// KAFKA_MESSAGE_ID_KEY sets it, and it is "laravel-kafka::message-id"
	// unless set.
	MessageIDKey string
	// CacheStore names the cache store keeping the signals of kafka:restart,
	// such as "database" or "redis". KAFKA_CACHE_STORE sets it, and the
	// application's default cache store is used when it is empty. Every
	// server running consumers must share the store.
	CacheStore string
	// Consumers are the consumers kafka:consume runs by name.
	Consumers []Definition
	// ConsumerMiddleware are the middleware every consumer's messages go
	// through, before the consumer's own middleware.
	ConsumerMiddleware []Middleware
	// ConfigureConsumers are functions that change every consumer, before the
	// consumer's own settings apply.
	ConfigureConsumers []func(builder *ConsumerBuilder)
}

// ConnectionConfig configures a connection to a Kafka cluster.
type ConnectionConfig struct {
	// Brokers is the comma separated list of brokers to bootstrap from.
	// KAFKA_BROKERS sets it for the default connection, and it is
	// "localhost:9092" unless set.
	Brokers string
	// SecurityProtocol is the protocol used to talk to the brokers, such as
	// PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL. KAFKA_SECURITY_PROTOCOL sets
	// it for the default connection. With SASL credentials, the SASL protocol
	// matching its encryption is used: SASL_SSL for SSL, and SASL_PLAINTEXT
	// otherwise.
	SecurityProtocol string
	// SASL authenticates the connection, when set. KAFKA_USERNAME,
	// KAFKA_PASSWORD and KAFKA_MECHANISM set it for the default connection.
	SASL *SASL
	// Options are librdkafka options applied to producers and consumers, such
	// as "debug". See
	// https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
	Options map[string]any
	// Producer configures the producer of the connection.
	Producer ProducerConfig
	// Consumer configures the consumers of the connection.
	Consumer ConsumerConfig

	// OnDeliveryReport is called with the delivery report of each message the
	// connection's producer publishes.
	OnDeliveryReport func(ctx context.Context, report DeliveryReport)
	// OnError is called with the errors librdkafka reports that aren't tied to
	// a message, such as brokers that can't be reached. Without it, they are
	// logged.
	OnError func(ctx context.Context, err error)
	// OnLog receives the log lines of librdkafka, instead of librdkafka
	// writing them to standard error.
	OnLog func(ctx context.Context, log LogEvent)
	// OnStatistics receives the JSON statistics librdkafka emits every
	// statistics.interval.ms, when that option is set.
	OnStatistics func(ctx context.Context, statistics string)
}

// SASL holds the credentials of a connection.
type SASL struct {
	// Mechanism is the SASL mechanism, such as PLAIN, SCRAM-SHA-256 or
	// SCRAM-SHA-512.
	Mechanism string
	Username  string
	Password  string
}

// ProducerConfig configures the producer of a connection.
type ProducerConfig struct {
	// FlushTimeout is how long a flush waits for the queued messages to be
	// delivered, before retrying. It is one second unless set.
	FlushTimeout time.Duration
	// FlushRetries is how many times a flush is attempted before it fails.
	// It is 10 unless set.
	FlushRetries int
	// FlushRetrySleep is how long to wait between flush attempts. It is
	// 100 milliseconds unless set.
	FlushRetrySleep time.Duration
	// TransactionTimeout is how long to wait for Kafka when initializing,
	// committing or aborting a transaction, on a connection with a
	// transactional.id. These calls wait for the transaction coordinator of
	// the cluster, and a commit also for its messages to be delivered, so
	// allow for the latency of your cluster. Each call waits up to this long,
	// or until the deadline of the context given to the transaction when it
	// is earlier. It is 30 seconds unless set, and zero means the default.
	TransactionTimeout time.Duration
	// Serializer turns the body of each message into bytes. It is a
	// [JSONSerializer] unless set.
	Serializer Serializer
	// Options are librdkafka options applied only to the producer.
	// KAFKA_COMPRESSION_TYPE sets compression.codec for the default
	// connection, and it is "snappy" unless set.
	Options map[string]any
}

// defaultTransactionTimeout is how long a transaction call waits for Kafka
// when the connection doesn't set its own timeout.
const defaultTransactionTimeout = 30 * time.Second

// transactionTimeout returns how long a transaction call waits for Kafka.
func (c *ProducerConfig) transactionTimeout() time.Duration {
	if c.TransactionTimeout <= 0 {
		return defaultTransactionTimeout
	}

	return c.TransactionTimeout
}

// ConsumerConfig configures the consumers of a connection.
type ConsumerConfig struct {
	// GroupID is the consumer group of the consumers that don't name one.
	// KAFKA_CONSUMER_GROUP_ID sets it for the default connection, and it is
	// the slug of APP_NAME unless set, so applications consuming from the same
	// cluster don't join each other's group by accident.
	GroupID string
	// AutoCommit stores the offset of each message once it is handled, and
	// librdkafka commits the stored offsets in the background.
	// KAFKA_AUTO_COMMIT sets it for the default connection, and it is on
	// unless set.
	AutoCommit bool
	// Timeout is how long a consumer waits for a message before polling
	// again. KAFKA_CONSUMER_DEFAULT_TIMEOUT sets it in milliseconds for the
	// default connection, and it is two seconds unless set.
	Timeout time.Duration
	// Deserializer turns the payload of each message into its body. It is a
	// [JSONDeserializer] unless set.
	Deserializer Deserializer
	// Options are librdkafka options applied only to consumers.
	// KAFKA_OFFSET_RESET sets auto.offset.reset for the default connection,
	// and it is "latest" unless set.
	Options map[string]any
}

// configFromEnv reads the package's settings from env, as the configuration
// file of the PHP package does.
func configFromEnv(env *config.Env, appName string) Config {
	if appName == "" {
		appName = "laravel"
	}

	var sasl *SASL
	if username := env.String("KAFKA_USERNAME", ""); username != "" {
		sasl = &SASL{
			Mechanism: env.String("KAFKA_MECHANISM", "PLAIN"),
			Username:  username,
			Password:  env.String("KAFKA_PASSWORD", ""),
		}
	}

	return Config{
		Default: env.String("KAFKA_CONNECTION", "default"),
		Connections: map[string]ConnectionConfig{
			"default": {
				Brokers:          env.String("KAFKA_BROKERS", "localhost:9092"),
				SecurityProtocol: env.String("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
				SASL:             sasl,
				Options:          map[string]any{},
				Producer: ProducerConfig{
					FlushTimeout:       time.Second,
					FlushRetries:       10,
					FlushRetrySleep:    100 * time.Millisecond,
					TransactionTimeout: defaultTransactionTimeout,
					Options: map[string]any{
						"compression.codec": env.String("KAFKA_COMPRESSION_TYPE", "snappy"),
					},
				},
				Consumer: ConsumerConfig{
					GroupID:    env.String("KAFKA_CONSUMER_GROUP_ID", str.Slug(appName)),
					AutoCommit: env.Bool("KAFKA_AUTO_COMMIT", true),
					Timeout:    time.Duration(env.Int("KAFKA_CONSUMER_DEFAULT_TIMEOUT", 2000)) * time.Millisecond,
					Options: map[string]any{
						"auto.offset.reset": env.String("KAFKA_OFFSET_RESET", "latest"),
					},
				},
			},
		},
		MessageIDKey: env.String("KAFKA_MESSAGE_ID_KEY", "laravel-kafka::message-id"),
		CacheStore:   env.String("KAFKA_CACHE_STORE", ""),
	}
}

// NewConnectionConfig returns the configuration of a connection to the given
// brokers, with the same defaults as the default connection, to add to
// [Config.Connections]:
//
//	kafka.New(func(cfg *kafka.Config) {
//		cfg.Connections["analytics"] = kafka.NewConnectionConfig("analytics-kafka:9092")
//	})
func NewConnectionConfig(brokers string) ConnectionConfig {
	return ConnectionConfig{
		Brokers: brokers,
		Options: map[string]any{},
		Producer: ProducerConfig{
			FlushTimeout:       time.Second,
			FlushRetries:       10,
			FlushRetrySleep:    100 * time.Millisecond,
			TransactionTimeout: defaultTransactionTimeout,
			Options:            map[string]any{},
		},
		Consumer: ConsumerConfig{
			AutoCommit: true,
			Timeout:    2 * time.Second,
			Options:    map[string]any{},
		},
	}
}

// validate reports the mistakes in cfg, such as a connection without brokers,
// so the application refuses to start instead of failing on the first message.
func (cfg *Config) validate() error {
	var errs []error
	if _, ok := cfg.Connections[cfg.Default]; !ok {
		errs = append(errs, fmt.Errorf("the default Kafka connection %q is not configured: add it to Config.Connections, or set KAFKA_CONNECTION to one of %s", cfg.Default, strings.Join(slices.Sorted(maps.Keys(cfg.Connections)), ", ")))
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.Connections)) {
		conn := cfg.Connections[name]
		if strings.TrimSpace(conn.Brokers) == "" {
			errs = append(errs, fmt.Errorf("the Kafka connection %q has no brokers: set its Brokers, or KAFKA_BROKERS for the default connection", name))
		}
		if conn.Producer.TransactionTimeout < 0 {
			errs = append(errs, fmt.Errorf("the transaction timeout of the Kafka connection %q is negative (%s): set Producer.TransactionTimeout to a positive duration, or leave it zero for the default of %s", name, conn.Producer.TransactionTimeout, defaultTransactionTimeout))
		}
	}
	if cfg.MessageIDKey == "" {
		errs = append(errs, errors.New("the Kafka message id key is empty: set KAFKA_MESSAGE_ID_KEY, or leave it unset"))
	}

	return errors.Join(errs...)
}

// securityProtocol returns the protocol to talk to the brokers with. With
// SASL credentials, it is the SASL protocol that keeps the encryption of the
// configured one.
func (c *ConnectionConfig) securityProtocol() string {
	if c.SASL == nil {
		return c.SecurityProtocol
	}

	return saslProtocol(c.SecurityProtocol)
}

// saslProtocol returns the SASL protocol matching the encryption of
// protocol: SASL_SSL for SSL and SASL_SSL, and SASL_PLAINTEXT otherwise.
func saslProtocol(protocol string) string {
	switch strings.ToUpper(protocol) {
	case "SSL", "SASL_SSL":
		return "SASL_SSL"
	default:
		return "SASL_PLAINTEXT"
	}
}

// producerOnlyOptions are the librdkafka options that only apply to
// producers, which consumers leave out.
var producerOnlyOptions = []string{
	"transactional.id", "transaction.timeout.ms", "enable.idempotence",
	"enable.gapless.guarantee", "queue.buffering.max.messages",
	"queue.buffering.max.kbytes", "queue.buffering.max.ms", "linger.ms",
	"message.send.max.retries", "retries", "retry.backoff.ms",
	"queue.buffering.backpressure.threshold", "compression.codec",
	"compression.type", "batch.num.messages", "batch.size",
	"delivery.report.only.error", "go.delivery.reports", "dr_cb", "dr_msg_cb",
	"sticky.partitioning.linger.ms", "acks", "request.required.acks",
	"message.timeout.ms", "delivery.timeout.ms", "partitioner",
}

// consumerOnlyOptions are the librdkafka options that only apply to
// consumers, which producers leave out.
var consumerOnlyOptions = []string{
	"partition.assignment.strategy", "session.timeout.ms",
	"heartbeat.interval.ms", "group.protocol.type",
	"coordinator.query.interval.ms", "max.poll.interval.ms",
	"enable.auto.commit", "auto.commit.interval.ms",
	"enable.auto.offset.store", "queued.min.messages",
	"queued.max.messages.kbytes", "fetch.wait.max.ms",
	"fetch.message.max.bytes", "max.partition.fetch.bytes", "fetch.max.bytes",
	"fetch.min.bytes", "fetch.error.backoff.ms", "offset.store.method",
	"isolation.level", "consume_cb", "rebalance_cb", "offset_commit_cb",
	"enable.partition.eof", "check.crcs", "allow.auto.create.topics",
	"auto.offset.reset", "group.id", "group.instance.id",
}

// clientOptions returns the options every client of the connection shares:
// the brokers, the security protocol and the SASL credentials.
func (c *ConnectionConfig) clientOptions() map[string]any {
	options := map[string]any{"bootstrap.servers": c.Brokers}
	if protocol := c.securityProtocol(); protocol != "" {
		options["security.protocol"] = protocol
	}

	return options
}

// saslOptions returns the SASL credentials as librdkafka options. They apply
// after every other option, so options can't replace them by accident.
func (c *ConnectionConfig) saslOptions() map[string]any {
	if c.SASL == nil {
		return nil
	}

	return map[string]any{
		"sasl.mechanisms": c.SASL.Mechanism,
		"sasl.username":   c.SASL.Username,
		"sasl.password":   c.SASL.Password,
	}
}

// Transactional tells whether the connection's producer has a
// transactional.id, in the connection's options or its producer options, so
// it only publishes messages inside transactions. A nil or empty
// transactional.id, such as one read from an environment variable that is not
// set, leaves the connection without transactions.
func (c *ConnectionConfig) Transactional() bool {
	value, ok := mergeOptions(c.Options, c.Producer.Options)["transactional.id"]

	return ok && value != nil && optionString(value) != ""
}

// producerOptions returns the librdkafka options of the connection's
// producer.
func (c *ConnectionConfig) producerOptions() map[string]any {
	options := mergeOptions(c.clientOptions(), c.Options, c.Producer.Options, c.saslOptions())
	for _, name := range consumerOnlyOptions {
		delete(options, name)
	}
	if !c.Transactional() {
		// librdkafka would make the producer transactional with an empty id.
		delete(options, "transactional.id")
	}

	return options
}

// mergeOptions merges sets of librdkafka options, a later set replacing the
// values of an earlier one.
func mergeOptions(sets ...map[string]any) map[string]any {
	options := map[string]any{}
	for _, set := range sets {
		maps.Copy(options, set)
	}

	return options
}

// optionString formats an option's value the way librdkafka reads it.
func optionString(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case bool:
		if v {
			return "true"
		}

		return "false"
	case time.Duration:
		return fmt.Sprint(v.Milliseconds())
	default:
		return fmt.Sprint(v)
	}
}
