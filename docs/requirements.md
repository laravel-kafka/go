---
title: Requirements
weight: 2
---

Laravel Kafka requires **Go 1.27+** and **Laravel for Go 0.2+** (the `go.laravel.com` module).

The package talks to Kafka through [librdkafka](https://github.com/confluentinc/librdkafka), using [confluent-kafka-go](https://github.com/confluentinc/confluent-kafka-go), so it needs [cgo](https://pkg.go.dev/cmd/cgo): a C compiler on the machine building your application, and `CGO_ENABLED=1`, which is the default when Go finds one. On Debian and Ubuntu, `build-essential` is enough. On macOS, the Xcode command line tools are.

confluent-kafka-go ships librdkafka prebuilt and linked statically for Linux (glibc and musl) and macOS, on amd64 and arm64, so there is nothing else to install, and your application still builds to a single binary. On Alpine, and other distributions using musl, build with the `musl` tag:

```shell
go build -tags musl .
```

To link against a librdkafka installed on your system instead, for example to enable a feature the prebuilt library doesn't have, build with the `dynamic` tag. The system library must then be available at runtime on every machine running your application. See the [confluent-kafka-go documentation](https://github.com/confluentinc/confluent-kafka-go#librdkafka) for details.
