# Later phases

- **Back-off**: growing waits between tries; today the wait is fixed.
- **Replaying dead letters**: a command that moves messages of `<topic>.dlq` back to `<topic>`.
- **More drivers**, in this order (`workspaces.md`):
  1. RabbitMQ: a topic is an exchange, a group a queue, `.dlq` its dead-letter exchange.
  2. NATS JetStream: a topic is a stream, a group a durable consumer. Plain NATS stays in
     leyyo/pubsub-mono.
  3. The clouds, with the aws / gcp / azure phase of leyyo/server-mono: SNS + SQS, GCP Pub/Sub,
     Azure Service Bus (a topic, a subscription per group). They keep and acknowledge messages, so
     they are brokers; leyyo/pubsub-mono was told on 2026-11-07.
- **Redpanda**: no package of its own; run the Kafka suite against it once and say so in the README.
- **Left out** (2026-11-07): ActiveMQ (JMS-era, no use yet), Pulsar (heavy to run, no use yet),
  Redis Streams (Redis is a cache without a disk, `cas.1.3`). Job queues live in
  leyyo/queue-mono, MQTT in leyyo/mqtt-mono.
