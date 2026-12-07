package kafka

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/console"
)

// consumeCommand runs a consumer of [Config.Consumers] by name.
type consumeCommand struct {
	maxMessages   int
	maxTime       int
	stopWhenEmpty bool
}

func (*consumeCommand) Name() string        { return "kafka:consume" }
func (*consumeCommand) Description() string { return "Consume Kafka messages with a consumer" }
func (*consumeCommand) LongRunning() bool   { return true }
func (*consumeCommand) WithTicks() bool     { return true }

// Signals traps the shutdown signals, so the consumer finishes the message it
// handles, stores its offset and leaves its group before exiting, instead of
// failing the message when its context ends.
func (*consumeCommand) Signals() []os.Signal { return console.ShutdownSignals() }

func (c *consumeCommand) Flags(flags *flag.FlagSet) {
	flags.IntVar(&c.maxMessages, "max-messages", 0, "Stop after handling the given number of `messages`")
	flags.IntVar(&c.maxTime, "max-time", 0, "Stop after the given number of `seconds`")
	flags.BoolVar(&c.stopWhenEmpty, "stop-when-empty", false, "Stop once there are no messages left in the assigned partitions")
}

func (*consumeCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{
		{Name: "consumer", Description: "The name of the consumer, as kafka:consumers lists it", Required: true},
	}
}

func (c *consumeCommand) Run(ctx context.Context, cli *console.Console) error {
	name := cli.Args[0]
	definition, ok := from(ctx).definition(name)
	if !ok {
		return fmt.Errorf("kafka: there is no consumer named %q: kafka:consumers lists the consumers of Config.Consumers", name)
	}

	consumer, err := ConsumerFor(definition).
		When(c.maxMessages > 0, func(b *ConsumerBuilder) { b.StopAfterMessages(c.maxMessages) }).
		When(c.maxTime > 0, func(b *ConsumerBuilder) { b.StopAfter(time.Duration(c.maxTime) * time.Second) }).
		When(c.stopWhenEmpty, func(b *ConsumerBuilder) { b.StopWhenEmpty() }).
		Build(ctx)
	if err != nil {
		return err
	}

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-cli.Signals:
			consumer.requestStop(StopSignal)
		case <-stop:
		}
	}()

	cli.Infof("Consuming %s with the %s consumer.", strings.Join(consumer.Topics(), ", "), consumer.Name())
	if err := consumer.Consume(ctx); err != nil {
		return err
	}
	cli.Successf("The %s consumer stopped: %s.", consumer.Name(), consumer.reason())

	return nil
}

// consumersCommand lists the consumers of [Config.Consumers].
type consumersCommand struct{}

func (*consumersCommand) Name() string        { return "kafka:consumers" }
func (*consumersCommand) Description() string { return "List the Kafka consumers" }

func (*consumersCommand) Run(ctx context.Context, cli *console.Console) error {
	m := from(ctx)
	if len(m.config.Consumers) == 0 {
		cli.Info("There are no consumers: add them to Config.Consumers.")

		return nil
	}

	rows := make([][]string, 0, len(m.config.Consumers))
	for _, definition := range m.config.Consumers {
		options := definition.ConsumerOptions()
		connection := options.Connection
		if connection == "" {
			connection = m.config.Default
		}
		group := options.Group
		if group == "" {
			if conn, ok := m.config.Connections[connection]; ok {
				group = conn.Consumer.GroupID
			}
		}
		rows = append(rows, []string{definitionName(definition), strings.Join(options.Topics, ", "), connection, group})
	}
	cli.Table([]string{"Name", "Topics", "Connection", "Group"}, rows)

	return nil
}
