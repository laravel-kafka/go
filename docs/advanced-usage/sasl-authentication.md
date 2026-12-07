---
title: SASL Authentication
weight: 3
---

SASL allows your producers and your consumers to authenticate to your Kafka cluster, which verifies their identity. It's also a secure way to enable your clients to endorse an identity.

SASL is configured per [connection](/advanced-usage/connections). The `default` connection reads it from the `KAFKA_USERNAME`, `KAFKA_PASSWORD` and `KAFKA_MECHANISMS` environment variables. It is used by the producer and by every consumer of the connection when it is set. The security protocol then becomes `SASL_SSL` when it is `SSL` or `SASL_SSL`, and `SASL_PLAINTEXT` otherwise, so setting credentials never removes the encryption of a connection:

```shell
KAFKA_BROKERS=kafka-1:9092,kafka-2:9092
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_MECHANISMS=SCRAM-SHA-512
KAFKA_USERNAME=my-app
KAFKA_PASSWORD=secret
```

Other connections set the `SASL` field of their configuration, in the function given to `kafka.New`:

```go
kafka.New(func(cfg *kafka.Config, env *config.Env) {
	analytics := kafka.NewConnectionConfig(env.String("KAFKA_ANALYTICS_BROKERS", "localhost:9092"))
	analytics.SecurityProtocol = "SASL_SSL"
	analytics.SASL = &kafka.SASL{
		Mechanism: "SCRAM-SHA-512",
		Username:  env.String("KAFKA_ANALYTICS_USERNAME", ""),
		Password:  env.String("KAFKA_ANALYTICS_PASSWORD", ""),
	}
	cfg.Connections["analytics"] = analytics
}),
```

To use different credentials for a single consumer, use the `WithSASL` method of the consumer builder. By default, `SASL_SSL` is used when the connection is encrypted, using `SSL` or `SASL_SSL`, and `SASL_PLAINTEXT` otherwise, so a consumer never connects with less encryption than its connection. To choose the protocol yourself, call `WithSecurityProtocol` as well:

```go
consumer, err := kafka.NewConsumer("orders").
	WithSASL("username", "password", "SCRAM-SHA-512").
	WithSecurityProtocol("SASL_SSL").
	Build(ctx)
```

The mechanism is any mechanism librdkafka supports, such as `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `GSSAPI` and `OAUTHBEARER`.

### OAUTHBEARER Authentication

If your Kafka cluster requires OAuth 2.0 (OAUTHBEARER) authentication, which is common with Confluent Cloud, AWS MSK with IAM, or enterprise deployments, let librdkafka fetch the tokens itself with its OIDC support. Set the `sasl.mechanisms` option to `OAUTHBEARER`, and the `sasl.oauthbearer.*` options, on the connection:

```go
conn := cfg.Connections["default"]
conn.SecurityProtocol = "SASL_SSL"
conn.Options["sasl.mechanisms"] = "OAUTHBEARER"
conn.Options["sasl.oauthbearer.method"] = "oidc"
conn.Options["sasl.oauthbearer.client.id"] = "my-client-id"
conn.Options["sasl.oauthbearer.client.secret"] = clientSecret
conn.Options["sasl.oauthbearer.token.endpoint.url"] = "https://idp.example.com/oauth2/token"
conn.Options["sasl.oauthbearer.extensions"] = "logicalCluster=lkc-xxxxx,identityPoolId=pool-xxxxx"
cfg.Connections["default"] = conn
```

The PHP package's `onOAuthBearerTokenRefresh` callback, which hands librdkafka tokens your own code fetches, has no equivalent in this package. See [migrating from the PHP package](/migrating-from-the-php-package).

### TLS Authentication

For using TLS authentication with Laravel Kafka you can configure your connection using the following options:

```go
conn := cfg.Connections["default"]
conn.SecurityProtocol = "SSL"
conn.Options["ssl.ca.location"] = "/some/location/kafka.crt"
conn.Options["ssl.certificate.location"] = "/some/location/client.crt"
conn.Options["ssl.key.location"] = "/some/location/client.key"
conn.Options["ssl.endpoint.identification.algorithm"] = "none"
cfg.Connections["default"] = conn
```
