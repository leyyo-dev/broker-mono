# Later phases

- **Back-off**: growing waits between tries; today the wait is fixed.
- **Replaying dead letters**: a command that moves messages of `<topic>.dlq` back to `<topic>`.
- **More drivers**: every driver of `workspaces.md` is done (Kafka, RabbitMQ, NATS JetStream, AWS,
  GCP, Azure); a new one comes when a use needs it. leyyo/pubsub-mono handed the clouds over on
  2026-11-07.
- **Redpanda**: no package of its own; run the Kafka suite against it once and say so in the README.
- **Left out** (2026-11-07): ActiveMQ (JMS-era, no use yet), Pulsar (heavy to run, no use yet),
  Redis Streams (Redis is a cache without a disk, `cas.1.3`). Job queues live in
  leyyo/queue-mono, MQTT in leyyo/mqtt-mono.
