---
title: Writing custom loggers
weight: 7
---

Consumers log the errors that happen while consuming messages, such as failed messages and retries, and producers log the messages Kafka could not deliver. There is no logger of the package's own to replace: failed messages are reported through the application's error handler with `laravel.Report`, which logs them and calls your report hook, and the rest is written with `slog`, with the context of the message. Every log line therefore goes through your application's [log channels](https://laravel.com/go/docs/logging), at the level and in the format they are configured with.

This makes it easy to change where the lines go, or to redact information from them. This can be useful for organizations that need to comply with data privacy regulations, such as the General Data Protection Regulation (GDPR). For example, if an error contains personally identifiable information (PII), a handler can redact it before it gets written to the log.

To do that, wrap the application's `slog.Handler` with the `LogHandler` option, in `bootstrap/app.go`. Your function receives the application's handler as `next`, and returns a handler that sees every record first:

```go
func Options() laravel.Options {
	return laravel.Options{
		LogHandler: func(next slog.Handler, env *config.Env) (slog.Handler, error) {
			return RedactEmails{next: next}, nil
		},
		// ...
	}
}
```

Here, `RedactEmails` stands for an `slog.Handler` of your own, which replaces the email addresses in each record before passing it to `next`. To forward failed messages to an error tracker instead, set the report hook in the `Errors` option. See [errors](https://laravel.com/go/docs/errors) and [logging](https://laravel.com/go/docs/logging) in the Laravel for Go documentation.

To log something of your own for each message, use a [middleware](/advanced-usage/middlewares), or listen to the package's [events](/advanced-usage/events), such as `MessageFailed`.
