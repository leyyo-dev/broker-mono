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

░██                  ░████░██
░██                 ░██   ░██
░██    ░██░██████░████████░██    ░██░██████
░██   ░██      ░██  ░██   ░██   ░██      ░██
░███████  ░███████  ░██   ░███████  ░███████
░██   ░██░██   ░██  ░██   ░██   ░██░██   ░██
░██    ░██░█████░██ ░██   ░██    ░██░█████░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 broker
🟩 kafka

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/broker-kafka

The Kafka driver of the Leyyo broker, through the official Confluent client
(`@confluentinc/kafka-javascript`, its KafkaJS-compatible API). It is the only package that
installs the client.

```bash
npm install @leyyo/core @leyyo/broker @leyyo/broker-kafka
```

```ts
KafkaBroker.create('main').attach(); // KAFKA_BROKERS=host1:9092;host2:9092
KafkaBroker.create('events').kafka({ brokers, ssl: true, sasl, partitions: 6 }).attach();
```

- `KAFKA_BROKERS` (`KafkaConfig`) is read when the broker connects, unless `.kafka({ brokers })`
  gives them.
- Missing topics are created with `partitions` partitions (3 by default), so the cluster's automatic
  topic creation can stay off.
- A received message also has `kafkaCall.partition` and `kafkaCall.offset` (text, 64-bit) in its
  context, next to the `messaging` fields of `@leyyo/core`.
