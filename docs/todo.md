# Later phases

- **Replaying dead letters** (phase 3): a command that moves the messages of `<topic>.dlq` back to
  `<topic>`, on every driver; maybe through the leyyo CLI.
- **More drivers**: every driver of `workspaces.md` is done (Kafka, RabbitMQ, NATS JetStream, AWS,
  GCP, Azure); a new one comes when a use needs it. leyyo/pubsub-mono handed the clouds over on
  2026-11-07.
- **Redpanda** (phase 3): no package of its own; run the Kafka suite against it once and say so
  in the README.
- **Left out** (2026-11-07): ActiveMQ (JMS-era, no use yet), Pulsar (heavy to run, no use yet),
  Redis Streams (Redis is a cache without a disk, `cas.1.3`). Job queues live in
  leyyo/queue-mono, MQTT in leyyo/mqtt-mono.
- **AWS and Azure against real servers** (2026-11-08): `@leyyo/broker-aws` was last run against
  LocalStack before the `dsr` migration; `localstack/localstack:latest` now asks for an account
  token (`LOCALSTACK_AUTH_TOKEN`), so `my-localstack` does not start. Run its suite with
  `BROKER_AWS_ENDPOINT` (LocalStack with a token, or a real account). `@leyyo/broker-azure` has
  not run against Service Bus or its emulator; run it with `BROKER_AZURE_CONNECTION_STRING`.
- **Hook transport on real servers** (2026-11-08): `brokerHookTransport` is tested only with
  `BrokerMemory`. On Kafka a reply group joins with a delay, so the first request of a channel
  may miss an answer that comes back very fast; check it against `my-kafka-test` and, if it does,
  start the reply subscription earlier or with `fromBeginning`. `consume` has no broadcast form
  yet (a command every instance must hear); `HookTransport.consume` takes no options.
