<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
░██                        ░██
░██                        ░██
░████████ ░██░████░███████ ░██    ░██░███████ ░██░████
░██    ░██░███   ░██    ░██░██   ░██░██    ░██░███
░██    ░██░██    ░██    ░██░███████ ░█████████░██
░███   ░██░██    ░██    ░██░██   ░██░██       ░██
░██░█████ ░██     ░███████ ░██    ░██░███████ ░██

                 ░██       ░██       ░██   ░██
                 ░██       ░██             ░██
░██░████░██████  ░████████ ░████████ ░██░████████░█████████████  ░████████
░███         ░██ ░██    ░██░██    ░██░██   ░██   ░██   ░██   ░██░██    ░██
░██     ░███████ ░██    ░██░██    ░██░██   ░██   ░██   ░██   ░██░██    ░██
░██    ░██   ░██ ░███   ░██░███   ░██░██   ░██   ░██   ░██   ░██░██   ░███
░██     ░█████░██░██░█████ ░██░█████ ░██    ░████░██   ░██   ░██ ░█████░██
                                                                       ░██
                                                                       ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 broker
🟩 rabbitmq
🟩 amqp

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/broker-rabbitmq

The RabbitMQ driver of the Leyyo broker, through `rabbitmq-client`, which reconnects on its own and
declares its queues again after a reconnect. It is the only package that installs the client.
The errors the client emits (a lost connection, a restart of the server, a failed ack, a cancel
by the server) are logged and never end the process; a lost connection marks the broker down
(`ping` fails) until the client is connected again.

```bash
npm install @leyyo/core @leyyo/broker @leyyo/broker-rabbitmq
```

```ts
BrokerRabbitmq.configure(BROKER_RABBITMQ_CONFIG); // BROKER_RABBITMQ_URL=amqp://...
BrokerRabbitmq.named('jobs').configure({ url, concurrency: 10 });
```

- `BROKER_RABBITMQ_*` (`BrokerRabbitmqConfig`) is read at bootstrap when the broker is configured
  with it; TLS and the timeouts of the connection go to `.native(...)`.
- Opening waits at most `connectionTimeout` of `.native(...)` (10 s by default; 0 counts as the
  default) and fails with `BrokerUnavailableError` when the server does not answer; closing waits
  as long at most.
- A topic is a durable fanout exchange; a consumer group is a quorum queue bound to the exchanges
  of its topics. Every group gets every message; the instances of a group share them.
- A broadcast group (`isBroadcast`) gets an exclusive queue that goes with its connection.
- `<topic>.dlq` has a queue of its own, so dead letters stay until they are read.
- A queue gets the messages published after it was bound: a message sent before any group
  subscribed is dropped, and `fromBeginning` has nothing to replay.
- `concurrency` (1 by default) is how many messages a consumer handles at once; 1 keeps the order
  of a queue, more may handle messages of one key out of order.
- Messages are sent with publisher confirms and kept on disk. RabbitMQ has no message key; the key
  travels in the `message-key` header. Every message gets a `messageId` (`messaging.messageId`).

<!-- lists:start -->

## Environment variables

| Key                                  | Type                 | Default    | Secret | Aliases |
| ------------------------------------ | -------------------- | ---------- | ------ | ------- |
| `BROKER_RABBITMQ_URL`                | text                 | (required) | secret |         |
| `BROKER_RABBITMQ_CONCURRENCY`        | integer \| undefined | (optional) |        |         |
| `BROKER_RABBITMQ_RETRIES`            | integer \| undefined | (optional) |        |         |
| `BROKER_RABBITMQ_RETRY_DELAY_MS`     | integer \| undefined | (optional) |        |         |
| `BROKER_RABBITMQ_RETRY_MAX_DELAY_MS` | integer \| undefined | (optional) |        |         |

Read only when an instance is configured with the config of the driver (on demand); an instance named other than `main` reads the same keys with its name after the prefix.

## Errors

The package defines no error classes.

## Developer error codes

The codes of the `DeveloperError`s the package throws: a mistake in the code or its setup, never a runtime failure.

| Code                    | Message                                                     |
| ----------------------- | ----------------------------------------------------------- |
| `leyyo.broker.not-open` | The RabbitMQ connection exists once the broker is connected |

## Literals

The package defines no literals.

<!-- lists:end -->
