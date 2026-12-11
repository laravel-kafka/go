---
title: Running consumers in production
weight: 3
---

Consumers are long running processes. In production, they need a process manager that keeps them running, restarts them when they exit, and stops them gracefully during deployments. Your application compiles to a single binary (see the Laravel for Go [deployment guide](https://laravel.com/go/docs/deployment)), and each consumer is that binary running the `kafka:consume` command:

```shell
./app kafka:consume store-order
```

## systemd

On Linux servers, systemd is the process manager Laravel for Go recommends for the server and the queue workers, and it runs consumers the same way. For example, this `/etc/systemd/system/store-order@.service` unit runs a [consumer](/consuming-messages/class-structure), and its `@` makes it a template, so you can start several processes of it:

```text
[Unit]
Description=Kafka consumer store-order (%i)
After=network.target

[Service]
WorkingDirectory=/var/www/app
ExecStart=/var/www/app/app kafka:consume store-order
Restart=always
RestartSec=1
KillSignal=SIGTERM
TimeoutStopSec=60

[Install]
WantedBy=multi-user.target
```

Start three processes of it:

```shell
sudo systemctl daemon-reload
sudo systemctl enable --now store-order@1 store-order@2 store-order@3
```

## Supervisor

Supervisor is a process monitor commonly used in Linux environments. To install it on Ubuntu, you may use the following command:

```shell
sudo apt-get install supervisor
```

On macOS, you can use Homebrew:

```shell
brew install supervisor
```

Supervisor configuration files are typically stored in the `/etc/supervisor/conf.d` directory. Within this directory, you may create any number of configuration files that instruct Supervisor how your processes should be monitored. For example, let's create a `store-order.conf` file that starts and monitors a [consumer](/consuming-messages/class-structure):

```text
[program:store-order]
directory=/var/www/app
process_name=%(program_name)s_%(process_num)02d
command=/var/www/app/app kafka:consume store-order
numprocs=3
autostart=true
autorestart=true
startsecs=1
startretries=10
stopwaitsecs=60
redirect_stderr=true
stdout_logfile=/var/log/supervisor/store-order.log
```

Once the configuration file has been created, update the Supervisor configuration and start the processes:

```shell
sudo supervisorctl reread
sudo supervisorctl update
sudo supervisorctl start store-order:*
```

### How many processes to run

Consumers of the same group share the partitions of the topics they consume, and each partition is consumed by a single consumer of the group. Running more consumer processes than partitions leaves the extra processes idle, so the number of processes should not exceed the number of partitions.

### Stopping gracefully

When your process manager stops a process, it sends a `SIGTERM` signal, and the consumer finishes the message it is handling before exiting, see [graceful shutdown](/advanced-usage/graceful-shutdown). The process manager waits a while before killing the process (`TimeoutStopSec` for systemd, `stopwaitsecs` for Supervisor), so set it higher than the longest time your handler may take to process a message, plus the consumer timeout. Retries of a failed message stop early when the consumer is asked to stop.

### Restarting after failures

When a message fails and there is no dead letter queue, the consumer stops and exits with status 1, so the message is consumed again once the process is restarted. Supervisor considers a process that exits within `startsecs` seconds of starting as a failed start, and gives up on it after `startretries` failed starts, so keep `startsecs` low. systemd gives up on a unit that restarts too often, as set by `StartLimitIntervalSec` and `StartLimitBurst`. Monitor the logs, since a message that always fails stops the consumer every time it is consumed.

## Restarting consumers after deployments

Consumers run the code they were built with, so they must be restarted after deploying a new binary. The `kafka:restart-consumers` command asks every running consumer to stop gracefully once it finishes the message it is handling, and your process manager starts them again with the new binary:

```shell
./app kafka:restart-consumers
```

To restart only some consumers, pass their names, as `kafka:consumers` lists them:

```shell
./app kafka:restart-consumers store-order send-receipt
```

The command stores the restart time in the cache store named by the `KAFKA_CACHE_STORE` environment variable, or the `CacheStore` field of the configuration, and in your application's default cache store when it is not set. Consumers check it every second, so every consumer must share that store. Use a store every server reaches, such as `database` or `redis`. The default store, `memory`, only reaches the process running the command, so the command warns when you use it, and it fails with the `discard` store, which keeps nothing. The cache keys are the same as the PHP package's, so the command of either package restarts the consumers of both when they share a Redis cache.

## Limiting how long consumers run

Go processes don't accumulate memory the way long running PHP processes do, so consumers can run for as long as you need. Still, a few things live for the whole run of a consumer, such as the values your handlers memoize with `laravel.Once`, which are remembered for the whole run rather than for each message. To start fresh regularly, make consumers stop after a number of messages or an amount of time, and let the process manager start them again:

```shell
./app kafka:consume store-order --max-messages=10000 --max-time=3600
```

## Producers in long running processes

Messages published with `kafka.Publish` are queued and delivered in the background. The package delivers them with its `kafka:flush` tick, every second, in every process that runs [ticks](https://laravel.com/go/docs/tasks#ticks), and once more when the process shuts down:

- **The server** and **queue workers** run the tick, so the messages published by your handlers and jobs are delivered within a second.
- **Consumers** run the tick too, and also flush the messages published while handling a message before its offset is stored or committed.
- **Other long running commands** run the tick when they implement `WithTicks() bool` returning `true`.
- **One off commands** don't run ticks. Call `kafka.Flush(ctx)` before they return, or publish with `kafka.PublishSync`.
