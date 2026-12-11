package kafka

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"strconv"
	"strings"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/str"
)

// consumeCommand runs a consumer of [Config.Consumers] by name.
type consumeCommand struct {
	maxMessages   limitFlag
	maxTime       limitFlag
	stopWhenEmpty bool
}

// limitFlag is a flag holding a limit as given, so Run can tell a limit
// that wasn't given from an invalid one.
type limitFlag struct {
	value string
	set   bool
}

func (f *limitFlag) String() string { return f.value }

func (f *limitFlag) Set(value string) error {
	f.value, f.set = value, true

	return nil
}

// parse returns the limit, and whether it was given. A limit given that
// isn't a whole number of at least 1 is an error naming the option.
func (f *limitFlag) parse(option string) (int, bool, error) {
	if !f.set {
		return 0, false, nil
	}
	limit, err := strconv.Atoi(f.value)
	if err != nil || limit < 1 {
		return 0, false, fmt.Errorf("the `--%s` option must be a whole number of at least 1, `%s` given", option, f.value)
	}

	return limit, true, nil
}

func (*consumeCommand) Name() string        { return "kafka:consume" }
func (*consumeCommand) Description() string { return "Consume Kafka messages with a consumer" }

func (*consumeCommand) LongRunning() bool { return true }
func (*consumeCommand) WithTicks() bool   { return true }

func (*consumeCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{Name: "CONSUMER", Description: "The consumer to run, as kafka:consumers lists it", Required: true}}
}

func (cmd *consumeCommand) Flags(flags *flag.FlagSet) {
	flags.Var(&cmd.maxMessages, "max-messages", "Stop after handling this `count` of messages")
	flags.Var(&cmd.maxTime, "max-time", "Stop after this many `seconds`, once the current message is handled")
	flags.BoolVar(&cmd.stopWhenEmpty, "stop-when-empty", false, "Stop once there are no messages left in the assigned partitions")
}

// Run consumes until the consumer stops. Ctrl+C and SIGTERM end ctx, and the
// consumer stops once it handled the current message, as queue:work finishes
// its running jobs.
func (cmd *consumeCommand) Run(ctx context.Context, c *console.Console) error {
	maxMessages, stopAfterMessages, err := cmd.maxMessages.parse("max-messages")
	if err != nil {
		return err
	}
	maxTime, stopAfterTime, err := cmd.maxTime.parse("max-time")
	if err != nil {
		return err
	}

	name := c.Args[0]
	definition, ok := From(ctx).definition(name)
	if !ok {
		return fmt.Errorf("consumer `%s` isn't defined; `kafka:consumers` lists the consumers of `Config.Consumers`", name)
	}

	consumer, err := ConsumerFor(definition).
		When(stopAfterMessages, func(b *ConsumerBuilder) *ConsumerBuilder { return b.StopAfterMessages(maxMessages) }).
		When(stopAfterTime, func(b *ConsumerBuilder) *ConsumerBuilder {
			return b.StopAfter(time.Duration(maxTime) * time.Second)
		}).
		When(cmd.stopWhenEmpty, func(b *ConsumerBuilder) *ConsumerBuilder { return b.StopWhenEmpty() }).
		Build(ctx)
	if err != nil {
		return err
	}
	consumer.observe = func(message *ConsumerMessage, outcome outcome, took time.Duration, err error) {
		printMessage(c, message, outcome, took, err)
	}

	c.Infof("Consuming `%s` with `%s`. Press Ctrl+C to stop.", strings.Join(consumer.Topics(), "`, `"), consumer.Name())
	if err := consumer.Consume(ctx); err != nil {
		// The consumer reported the message that stopped it, so the command
		// only prints the error and fails, without reporting it again.
		if _, stopped := errors.AsType[*StoppedOnFailureError](err); stopped {
			return &console.ExitError{Code: 1, Err: err}
		}

		return err
	}

	switch consumer.reason() {
	case StopRestart:
		c.Info("Restart signal received.")
	case StopEmpty:
		c.Info("No messages left.")
	case StopMessageLimit:
		c.Infof("Handled %d %s.", consumer.ConsumedMessagesCount(), str.Plural("message", consumer.ConsumedMessagesCount()))
	case StopTimeLimit:
		c.Info("Time limit reached.")
	}

	return nil
}

// printMessage prints what happened to a message, as queue:work prints each
// job. Failures are reported to the logs, so --quiet hides every line.
func printMessage(c *console.Console, message *ConsumerMessage, outcome outcome, took time.Duration, err error) {
	if c.Verbosity == console.Quiet {
		return
	}

	line := fmt.Sprintf("%s [%d] %d", message.Topic, message.Partition, message.Offset)
	if outcome != consumed {
		line += " " + string(outcome)
	}
	line += "  " + c.Paint(console.Muted, elapsed(took))
	if err != nil {
		line += "\n" + err.Error()
	}

	switch outcome {
	case consumed:
		c.Success(line)
	case failed:
		c.Error(line)
	default:
		c.Warn(line)
	}
}

// elapsed formats a duration the way queue:work does, rounded to what's
// worth reading.
func elapsed(d time.Duration) string {
	switch {
	case d < time.Millisecond:
		return d.Round(time.Microsecond).String()
	case d < time.Second:
		return d.Round(100 * time.Microsecond).String()
	default:
		return d.Round(10 * time.Millisecond).String()
	}
}

// consumersCommand lists the consumers of [Config.Consumers].
type consumersCommand struct{}

func (*consumersCommand) Name() string        { return "kafka:consumers" }
func (*consumersCommand) Description() string { return "List the Kafka consumers" }

func (*consumersCommand) Run(ctx context.Context, c *console.Console) error {
	k := From(ctx)
	if len(k.config.Consumers) == 0 {
		c.Info("No Kafka consumers are defined. Create one with `make:kafka-consumer`.")

		return nil
	}

	rows := make([][]string, 0, len(k.config.Consumers))
	for _, definition := range k.config.Consumers {
		options := definition.ConsumerOptions()
		connection := options.Connection
		if connection == "" {
			connection = k.config.Default
		}
		group := options.Group
		if conn, ok := k.config.Connections[connection]; ok && group == "" {
			group = conn.Consumer.GroupID
		}
		rows = append(rows, []string{definitionName(definition), strings.Join(options.Topics, ", "), connection, group})
	}
	c.Table([]string{"Consumer", "Topics", "Connection", "Group"}, rows)

	return nil
}
