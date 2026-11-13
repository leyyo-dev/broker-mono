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
BrokerKafka.configure(BROKER_KAFKA_CONFIG); // BROKER_KAFKA_BROKERS=h1:9092;h2:9092
BrokerKafka.create('events')
  .configure({ brokers, ssl: true, partitions: 6 })
  .native({ sasl: { mechanism: 'plain', username, password } })
  .attach();
```

- `BROKER_KAFKA_*` (`BrokerKafkaConfig`) is read at bootstrap when the broker is configured with
  it; SASL, TLS objects and the client's timeouts go to `.native(...)`.
- Missing topics are created with `partitions` partitions (3 by default), so the cluster's automatic
  topic creation can stay off.
- A received message also has `kafkaCall.partition` and `kafkaCall.offset` (text, 64-bit) in its
  context, next to the `messaging` fields of `@leyyo/core`.
- Redpanda speaks the Kafka protocol and needs no package of its own: give its brokers to this
  driver. The driver's suite (publish and consume, retries, dead letters and their replay, the
  hook transport, partitions after a rebalance) passed against Redpanda 26.2.7 on 2026-11-13.

<!-- lists:start -->

## Environment variables

| Key                               | Type                 | Default    | Secret | Aliases |
| --------------------------------- | -------------------- | ---------- | ------ | ------- |
| `BROKER_KAFKA_BROKERS`            | List<text>           | (required) |        |         |
| `BROKER_KAFKA_CLIENT_ID`          | text \| undefined    | (optional) |        |         |
| `BROKER_KAFKA_SSL`                | boolean \| undefined | (optional) |        |         |
| `BROKER_KAFKA_PARTITIONS`         | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_RETRIES`            | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_RETRY_DELAY_MS`     | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_RETRY_MAX_DELAY_MS` | integer \| undefined | (optional) |        |         |

Read only when an instance is configured with the config of the driver (on demand); an instance named other than `main` reads the same keys with its name after the prefix.

## Errors

The package defines no error classes.

## Developer error codes

The codes of the `DeveloperError`s the package throws: a mistake in the code or its setup, never a runtime failure.

| Code                                 | Message                                              |
| ------------------------------------ | ---------------------------------------------------- |
| `leyyo.broker.kafka.missing-brokers` | Give at least one broker                             |
| `leyyo.broker.not-open`              | The Kafka client exists once the broker is connected |

## Literals

The package defines no literals.

<!-- lists:end -->
