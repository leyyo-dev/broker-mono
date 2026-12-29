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

░█████████████  ░███████ ░████████  ░███████
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██ ░███████ ░██    ░██ ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

_Common interfaces and providers for connecting to message brokers._

🟩 leyyo
🟩 monorepo

🟦 typescript

🟥 x-monorepo

# @leyyo/broker-mono

Message brokers of the Leyyo platform for Node.js: the broker base and its drivers. A broker is
named and closes at shutdown; one with listeners opens at bootstrap, one without opens on its
first publish, so a publish-only service loads its driver's library only then (the memory broker
of the tests opens at bootstrap). Publishing writes the correlation id and the data
version as headers; every received message runs in a context of its own, is tried again when it
fails, and goes to `<topic>.dlq` at the end. Where a platform pushes the messages (an edge
queue consumer, a push subscription), the listeners run in push mode and take them through
`listeners.deliver(...)`. Each workspace versions on its own.

**Behaviour change (2026-11-27, broker-308): a start no longer fails when a broker is down.** A
broker without listeners is not opened at start, so an unreachable server or a wrong secret no
longer stops the start; its first publish fails instead (`BrokerUnavailableError`, or the
driver's authentication error). What tells it now:

- the log: `connection left for its first use` (`info`, once per broker at start) and
  `connection opened on its first use` (`info`, at its first open), both with `area: 'broker'`
  and the broker's name (common-t1668); a failed open of an optional broker is logged as `connection down`;
- readiness: the check `broker-<name>` of an optional broker answers `UP` with
  `{ connection: 'idle' }` until the first use (a required one is opened by its check, so a server
  that is down reads `DOWN` before the first publish), then pings the server like the check of an eager broker, so a server lost after the first
  use shows there;
- `.configure({ eager: true })`, `BROKER_<DRIVER>_EAGER=true` or `BROKER_EAGER=true` bring back the
  open at start, and with it the failed start, where a late credential error matters more.

The config of every broker is still read at start: a wrong or missing key still stops it.

| Workspace                                                                                        | Package                                                                                        | What it is                                                                                                              |
| ------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| [base](https://github.com/leyyo-dev/broker-mono/tree/main/workspaces/base)                       | [`@leyyo/broker`](https://www.npmjs.com/package/@leyyo/broker)                                 | the broker base and a memory broker                                                                                     |
| [testing](https://github.com/leyyo-dev/broker-mono/tree/main/workspaces/testing)                 | [`@leyyo/broker-testing`](https://www.npmjs.com/package/@leyyo/broker-testing)                 | the shared driver tests, on Vitest; a dev dependency of tests only                                                      |
| [records](https://github.com/leyyo-dev/broker-mono/tree/main/workspaces/records)                 | [`@leyyo/broker-records`](https://www.npmjs.com/package/@leyyo/broker-records)                 | the inbox of a broker's consumers on the records of `@leyyo/record`                                                     |
| [schema-registry](https://github.com/leyyo-dev/broker-mono/tree/main/workspaces/schema-registry) | [`@leyyo/broker-schema-registry`](https://www.npmjs.com/package/@leyyo/broker-schema-registry) | the JSON, Avro or Protobuf schema of every event in a Confluent-API or AWS Glue schema registry, its id in each message |
| [kafka](https://github.com/leyyo-dev/broker-mono/tree/main/workspaces/kafka)                     | [`@leyyo/broker-kafka`](https://www.npmjs.com/package/@leyyo/broker-kafka)                     | the Kafka driver, through the official Confluent client; Redpanda too                                                   |
| [rabbitmq](https://github.com/leyyo-dev/broker-mono/tree/main/workspaces/rabbitmq)               | [`@leyyo/broker-rabbitmq`](https://www.npmjs.com/package/@leyyo/broker-rabbitmq)               | the RabbitMQ driver, through rabbitmq-client                                                                            |
| [nats](https://github.com/leyyo-dev/broker-mono/tree/main/workspaces/nats)                       | [`@leyyo/broker-nats`](https://www.npmjs.com/package/@leyyo/broker-nats)                       | the NATS JetStream driver, through the official nats.js client                                                          |
| [aws](https://github.com/leyyo-dev/broker-mono/tree/main/workspaces/aws)                         | [`@leyyo/broker-aws`](https://www.npmjs.com/package/@leyyo/broker-aws)                         | the AWS driver: SNS topics and SQS queues, through the AWS SDK                                                          |
| [gcp](https://github.com/leyyo-dev/broker-mono/tree/main/workspaces/gcp)                         | [`@leyyo/broker-gcp`](https://www.npmjs.com/package/@leyyo/broker-gcp)                         | the Google Cloud driver: Pub/Sub topics and subscriptions                                                               |
| [azure](https://github.com/leyyo-dev/broker-mono/tree/main/workspaces/azure)                     | [`@leyyo/broker-azure`](https://www.npmjs.com/package/@leyyo/broker-azure)                     | the Azure driver: Service Bus topics and subscriptions                                                                  |

The reasons behind the design of the base and of each driver are in `docs/design.md`.

## Commands

| Command                    | What it does                                                           |
| -------------------------- | ---------------------------------------------------------------------- |
| `npm run check`            | typecheck, lint, format check, knip and the tests                      |
| `npm run build`            | builds every workspace into its `dist/`                                |
| `npm test`                 | runs the tests; a driver's suite runs only when its server key is set  |
| `npm run fix`              | formats and fixes lint problems                                        |
| `leyyo commit "<message>"` | commits everything, raising the version of every workspace when needed |
| `leyyo publish`            | pushes, tests, builds and publishes every workspace the registry lacks |
