package kafka

import (
	"context"
	"flag"
	"fmt"
	"strings"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/str"
)

// consumeCommand runs a consumer of [Config.Consumers] by name.
type consumeCommand struct {
	maxMessages   int
	maxTime       int
	stopWhenEmpty bool
}

func (*consumeCommand) Name() string        { return "kafka:consume" }
func (*consumeCommand) Description() string { return "Consume Kafka messages with a consumer" }

func (*consumeCommand) LongRunning() bool { return true }
func (*consumeCommand) WithTicks() bool   { return true }

func (*consumeCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{Name: "CONSUMER", Description: "The consumer to run, as kafka:consumers lists it", Required: true}}
}

func (cmd *consumeCommand) Flags(flags *flag.FlagSet) {
	flags.IntVar(&cmd.maxMessages, "max-messages", 0, "Stop after handling this `count` of messages")
	flags.IntVar(&cmd.maxTime, "max-time", 0, "Stop after this many `seconds`, once the current message is handled")
	flags.BoolVar(&cmd.stopWhenEmpty, "stop-when-empty", false, "Stop once there are no messages left in the assigned partitions")
}

// Run consumes until the consumer stops. Ctrl+C and SIGTERM end ctx, and the
// consumer stops once it handled the current message, as queue:work finishes
// its running jobs.
func (cmd *consumeCommand) Run(ctx context.Context, c *console.Console) error {
	name := c.Args[0]
	definition, ok := from(ctx).definition(name)
	if !ok {
		return fmt.Errorf("consumer `%s` isn't defined; `kafka:consumers` lists the consumers of `Config.Consumers`", name)
	}

	consumer, err := ConsumerFor(definition).
		When(cmd.maxMessages > 0, func(b *ConsumerBuilder) *ConsumerBuilder { return b.StopAfterMessages(cmd.maxMessages) }).
		When(cmd.maxTime > 0, func(b *ConsumerBuilder) *ConsumerBuilder {
			return b.StopAfter(time.Duration(cmd.maxTime) * time.Second)
		}).
		When(cmd.stopWhenEmpty, func(b *ConsumerBuilder) *ConsumerBuilder { return b.StopWhenEmpty() }).
		Build(ctx)
	if err != nil {
		return err
	}
	consumer.observe = func(message *ConsumerMessage, outcome Outcome, took time.Duration, err error) {
		printMessage(c, message, outcome, took, err)
	}

	c.Infof("Consuming `%s` with `%s`. Press Ctrl+C to stop.", strings.Join(consumer.Topics(), "`, `"), consumer.Name())
	if err := consumer.Consume(ctx); err != nil {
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
func printMessage(c *console.Console, message *ConsumerMessage, outcome Outcome, took time.Duration, err error) {
	if c.Verbosity == console.Quiet {
		return
	}

	line := fmt.Sprintf("%s [%d] %d", message.Topic, message.Partition, message.Offset)
	if outcome != Consumed {
		line += " " + string(outcome)
	}
	line += "  " + c.Paint(console.Muted, elapsed(took))
	if err != nil {
		line += "\n" + err.Error()
	}

	switch outcome {
	case Consumed:
		c.Success(line)
	case Failed:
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
	k := from(ctx)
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
