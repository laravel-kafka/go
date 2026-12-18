# Laravel Kafka for Go
![art/laravel-kafka.png](art/laravel-kafka.png)

[![Latest Version](https://img.shields.io/github/v/tag/mateusjunges/laravel-kafka-go?label=Latest%20version)](https://github.com/mateusjunges/laravel-kafka-go/tags)
[![Go Reference](https://pkg.go.dev/badge/go.laravelkafka.com.svg)](https://pkg.go.dev/go.laravelkafka.com)
[![MIT Licensed](https://img.shields.io/badge/license-MIT-brightgreen.svg?style=flat)](LICENSE)
[![Tests](https://github.com/mateusjunges/laravel-kafka-go/actions/workflows/tests.yml/badge.svg)](https://github.com/mateusjunges/laravel-kafka-go/actions/workflows/tests.yml)

Do you use Kafka in your Laravel for Go applications? Most Kafka clients give you a lot of power, but very little help: you end up writing the same producer setup, consumer loop, retry logic and dead letter queue handling over and over again, and testing all of that is painful.

This package is a port of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) PHP package, and provides the same nice way of producing and consuming Kafka messages in your [Laravel for Go](https://laravel.com/go) applications.

# Sponsor my work!
If you think this package helped you in any way, you can sponsor me on GitHub!

[![Sponsor Me](art/sponsor.png)](https://github.com/sponsors/mateusjunges)

- My personal website: https://mateusjunges.com
- Follow me on Twitter: https://twitter.com/mateusjungess
- Follow me on Bluesky: https://bsky.app/profile/mateusjunges.com

# Documentation
You can [find the documentation for this package here](https://laravelkafka.com/)

# Testing
Run `go test -race ./...` to test this package. The tests run against the mock cluster of librdkafka, so they need no broker.

Run `go test -run '^$' -bench '^BenchmarkPublish$' .` to compare synchronous sends, bulk publishing, mixed traffic and flushing after each message. The benchmark uses the mock cluster by default. To measure against Kafka, set `KAFKA_BENCHMARK_BROKERS` to a test cluster where the benchmark can write to the `laravel-kafka-benchmark` and `laravel-kafka-benchmark-sync` topics.

# Credits
- [Mateus Junges](https://twitter.com/mateusjungess)

# License
The Laravel Kafka for Go package is open-sourced software licenced under the [MIT][mit] License. Please see the [License File][license] for more information.

[license]: LICENSE
[mit]: https://opensource.org/licenses/MIT
