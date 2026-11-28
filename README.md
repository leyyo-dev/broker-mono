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

| Workspace | Folder                | Package                  | What it is                                                            |
| --------- | --------------------- | ------------------------ | --------------------------------------------------------------------- |
| base      | `workspaces/base`     | `@leyyo/broker`          | the broker base and a memory broker                                   |
| testing   | `workspaces/testing`  | `@leyyo/broker-testing`  | the shared driver tests, on Vitest; a dev dependency of tests only    |
| kafka     | `workspaces/kafka`    | `@leyyo/broker-kafka`    | the Kafka driver, through the official Confluent client; Redpanda too |
| rabbitmq  | `workspaces/rabbitmq` | `@leyyo/broker-rabbitmq` | the RabbitMQ driver, through rabbitmq-client                          |
| nats      | `workspaces/nats`     | `@leyyo/broker-nats`     | the NATS JetStream driver, through the official nats.js client        |
| aws       | `workspaces/aws`      | `@leyyo/broker-aws`      | the AWS driver: SNS topics and SQS queues, through the AWS SDK        |
| gcp       | `workspaces/gcp`      | `@leyyo/broker-gcp`      | the Google Cloud driver: Pub/Sub topics and subscriptions             |
| azure     | `workspaces/azure`    | `@leyyo/broker-azure`    | the Azure driver: Service Bus topics and subscriptions                |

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
