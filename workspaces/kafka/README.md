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
🟩 stable
🟩 node-only

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: stable — follows semantic versioning from 1.0.

Runtime: Node.js only (@confluentinc/kafka-javascript).

# @leyyo/broker-kafka

The Kafka driver of the Leyyo broker, through the official Confluent client
(`@confluentinc/kafka-javascript`, its KafkaJS-compatible API). It is the only package that
installs the client.

```bash
npm install @leyyo/core @leyyo/broker @leyyo/broker-kafka
```

The client is a native module over librdkafka. Its releases ship prebuilt binaries for the Node.js
versions of their time (Node.js 24 on 2026-11-26, not 26). On a Node.js without one, `npm install`
builds librdkafka from source: it needs a C/C++ toolchain and Python (Xcode Command Line Tools on
macOS, `build-essential` and `python3` in a Debian image) and takes minutes. An image of a service
that uses Kafka runs on a Node.js with a prebuilt binary, or brings the toolchain in its build
stage.

```ts
BrokerKafka.configure(BROKER_KAFKA_CONFIG); // BROKER_KAFKA_BROKERS=h1:9092;h2:9092
BrokerKafka.create('events')
  .configure({ brokers, ssl: true, partitions: 6 })
  .native({ sasl: { mechanism: 'plain', username, password } })
  .attach();
```

- `BROKER_KAFKA_*` (`BrokerKafkaConfig`) is read at bootstrap when the broker is configured with
  it; SASL and the client's timeouts go to `.native(...)`.
- The broker opens at bootstrap when a listener uses it or it is eager (`eager: true`,
  `BROKER_KAFKA_EAGER`, or `BROKER_EAGER` for every broker), else on its first publish; the client is
  loaded and the connection made then. `listeners: false` (`BROKER_KAFKA_LISTENERS=off`, or
  `BROKER_LISTENERS=off`) holds its listeners back until `listeners.start(...)` of `@leyyo/broker`.
- Missing topics are created with `partitions` partitions (3 by default), so the cluster's automatic
  topic creation can stay off.
- Polling never waits for a handler: the partition reader queues each message and the library goes
  on fetching. A rebalance that revokes a partition does wait: the messages in hand finish with
  all their tries and are committed before the partition goes, and the consumer does not poll
  meanwhile. So a consumer's poll interval (the library's `rebalanceTimeout`, 300 s by default;
  librdkafka gets twice it as `max.poll.interval.ms`) must outlast all the tries of a message: `(retries + 1) x
(handlerTimeoutMs + handlerGraceMs)` plus the waits between them and 30 s. When they may take longer, the driver
  raises it for that consumer (and warns: a rebalance then waits as long for a busy member); beyond
  12 h, what librdkafka allows, `subscribe` fails with `leyyo.broker.kafka.handling-too-long`.
- A received message also has `kafkaCall.partition` and `kafkaCall.offset` (text, 64-bit) in its
  context, next to the `messaging` fields of `@leyyo/core`; they are also the span attributes
  `messaging.destination.partition.id` and `messaging.kafka.offset` of its `process <topic>` span
  (tracing of `@leyyo/broker`).
- `shouldFrameSchemaId: true` (`BROKER_KAFKA_SHOULD_FRAME_SCHEMA_ID`, off by default) writes and
  reads the id of a message's schema in the Confluent wire format, for the serializers and
  deserializers of Confluent (JSON Schema): the `schema-id` header of
  `@leyyo/broker-schema-registry` becomes the magic byte `0` and four big-endian bytes of the id
  in front of the JSON text, and a received value that begins with that byte gives the header
  back; a message without the header and a plain JSON value pass as they are, and a dead letter
  is framed again (broker-t554, broker-t556). Avro and Protobuf values have the format with or
  without the option (broker-t584, broker-t585). Every producer and consumer of the topic must read
  the format. An id that is no integer of 1 to 2147483647 is
  `leyyo.broker.kafka.schema-id-unframed`, a CloudEvent in structured mode
  `leyyo.broker.kafka.framed-cloud-event`. Verified on Apache Kafka 4.1 with
  Confluent's own registry and Java serializers, both ways (broker-t588), and with Apicurio Registry
  3.4.1 (2026-12-24). A payload that only looks like JSON after its id is left to the registry
  package, which has its schema (broker-t589).
- Redpanda speaks the Kafka protocol and needs no package of its own: give its brokers to this
  driver. The driver's suite (publish and consume, retries, dead letters and their replay, the
  hook transport, partitions after a rebalance) passed against Redpanda 26.2.7 on 2026-11-13.
  One difference for code that cleans up with the admin client (the driver deletes no group
  itself): an empty consumer group whose last committed offsets went with its deleted topic is
  gone at once on Redpanda, so `deleteGroups` answers `GROUP_ID_NOT_FOUND`; Apache Kafka 4.1
  still lists it until its next cleanup round. Neither server promises the group outlives its
  topics: list the groups first, or delete the group before its topics (measured 2026-12-23).
- By librdkafka's code, a message too large is `BrokerMessageTooLargeError` (413), a full
  producer queue or a quota of the cluster `BrokerQuotaError` (429), a timed-out request or
  delivery `BrokerTimeoutError` (504); none of them marks the broker down. A consumer that cannot
  connect, subscribe or run is disconnected before the error is thrown.
- **Behaviour change (2026-12-25):** a cluster that cannot be reached marks the broker down
  (broker-t606). When the producer of the library writes an error, the driver asks the cluster for
  its topics; no answer reports the broker down (about 5 s after the cluster went away) and it is
  asked again, with a growing wait, until it answers. An optional broker then fails its publishes at
  once with `BrokerUnavailableError` (503), and a timeout meanwhile is that error too. Before, the
  broker counted as up and a publish could wait up to `callTimeoutMs` (120 s). The `logger` of
  `.native(...)` still gets every line of the producer; with a `logLevel` alone they go to the log
  of Leyyo.
- A limit of the library: with an OAuth token callback (`sasl.oauthBearerProvider` of
  `.native(...)`), a callback that throws makes the admin client of librdkafka emit `'error'`. The
  KafkaJS layer of the Confluent client keeps that client private and puts no listener on it (it
  does for the producer and the consumers), so the driver cannot catch it and the process ends. A
  token callback must catch its own errors and return a token or reject; never throw.

**Behaviour change (2026-12-03, common-1660):** TLS is on by default off loopback, with the
server's certificate verified, in every environment, through the transport policy of `@leyyo/core`
(`transportPolicy`). Before, the connection was plain text (and SASL sent its credentials in it)
unless `ssl` was set.

- Without `ssl` (`BROKER_KAFKA_SSL`), a broker list with a host off loopback gets `ssl: true`; a
  cluster without TLS then fails the connect. On loopback (`localhost`, `127.0.0.1`, `::1`) nothing
  changes: the `ssl` of `.native(...)`, plain text without one.
- `ssl: false` off loopback is refused at attach (or when the config is read, at start) with
  `leyyo.core.transport.refused`. Every bootstrap broker is checked; the brokers the cluster
  announces later are reached with the same `ssl` but not checked by address.
- The KafkaJS layer of the Confluent client takes `ssl` as a boolean only (a TLS object is refused
  by the library), so `ssl: true` always verifies the certificate against librdkafka's CA store; a
  private CA is not given through `.native(...)`.
- Fix: turn TLS on at the cluster. Only when something else protects the path (a service mesh
  doing mTLS, a cluster on a closed network), give the connection an exception with its reason,
  `.configure({ ..., ssl: false, insecure: { reason: 'mTLS by the mesh' } })` or
  `BROKER_KAFKA_INSECURE_REASON`, or trust the network of the deployment
  (`TRANSPORT_TRUSTED_HOSTS`). The reason is required in
  `staging` and `production`; every exception is warned about once and listed in the health output
  (`transport-exceptions`).

### The partition reader

The library fetches only while no message is in hand, so a handler run inside its own
`eachMessage` (and the retries of a slow message) held every other partition of the consumer once
the few messages already fetched were done. The driver reads with a reader of its own instead:

- The library's `eachMessage` only queues the message on its partition and returns at once, so the
  library keeps fetching. The reader handles up to `concurrency` partitions at once (else
  `partitions`, else 3), each partition one message after the other, in its order; a message in
  hand or its retries hold only its own partition.
- A partition with 100 messages waiting is paused, and resumed once 50 or fewer wait, which bounds
  the memory of a partition that falls behind.
- Commits are explicit: the library's `autoCommit` is off (it would commit a message as soon as it
  is queued), and the reader commits the next offset of each message once it is handled; offsets
  handled while a commit is under way go in the next one. A failed commit is logged as a warning;
  the messages may come again to the next reader of the partition.
- A message given back (its tries in the process failed back to the driver) drops the messages
  queued behind it, and its partition is sought back to its offset, so it comes again first. The
  driver counts the deliveries of that offset (`deliveryCount`), per partition, in the process.
- A rebalance that revokes partitions waits for the messages in hand of those partitions, commits
  them and drops the messages still queued there; the next reader of a partition begins at the
  committed offset. **Behaviour change (2026-12-25):** when the partitions were lost already (the
  group took this consumer for dead), the message in hand may run elsewhere: its `message.signal`
  and the calls it makes are aborted with `BrokerUnavailableError` (`op: 'partition'`) and it is not
  tried again here (broker-t631). A stop takes no new message, waits for those in hand and commits them before
  the consumer leaves its group.
- A listener reads only after the start succeeds, while the service may already answer calls. A
  group without committed offsets would then begin at the end of that later moment and skip what
  was published in between, so the reader takes the end offsets when it subscribes and its first
  assignment begins there for every partition still without a committed offset (`fromBeginning`
  begins at the start as before). When the offsets cannot be read, a warning is logged and Kafka's
  own start applies.

<!-- lists:start -->

## Environment variables

| Key                                   | Type                 | Default    | Secret | Aliases |
| ------------------------------------- | -------------------- | ---------- | ------ | ------- |
| `BROKER_KAFKA_BROKERS`                | List<text>           | (required) |        |         |
| `BROKER_KAFKA_CLIENT_ID`              | text \| undefined    | (optional) |        |         |
| `BROKER_KAFKA_SSL`                    | boolean \| undefined | (optional) |        |         |
| `BROKER_KAFKA_PARTITIONS`             | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_CONCURRENCY`            | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_RETRIES`                | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_RETRY_DELAY_MS`         | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_RETRY_MAX_DELAY_MS`     | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_HANDLER_TIMEOUT_MS`     | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_HANDLER_GRACE_MS`       | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_EVENT_LEDGER`           | text \| undefined    | (optional) |        |         |
| `BROKER_KAFKA_EVENT_WINDOW_MS`        | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_CALL_TIMEOUT_MS`        | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_MAX_TOPICS`             | integer \| undefined | (optional) |        |         |
| `BROKER_KAFKA_IS_BAGGAGE_TRUSTED`     | boolean \| undefined | (optional) |        |         |
| `BROKER_KAFKA_EAGER`                  | boolean \| undefined | (optional) |        |         |
| `BROKER_KAFKA_LISTENERS`              | boolean \| undefined | (optional) |        |         |
| `BROKER_KAFKA_SHOULD_FRAME_SCHEMA_ID` | boolean \| undefined | (optional) |        |         |
| `BROKER_KAFKA_INSECURE_REASON`        | text \| undefined    | (optional) |        |         |

Read only when an instance is configured with the config of the driver (on demand); an instance named other than `main` reads the same keys with its name after the prefix.

## Errors

The package defines no error classes.

## Developer error codes

The codes of the `DeveloperError`s the package throws: a mistake in the code or its setup, never a runtime failure.

| Code                                    | Message                                                                                                                   |
| --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `leyyo.broker.kafka.framed-cloud-event` | A CloudEvent in structured mode cannot be written in the Confluent wire format                                            |
| `leyyo.broker.kafka.handling-too-long`  | The tries of one message of \<group> may take \<maxHandlingMs> ms, longer than Kafka lets a rebalance wait for a consumer |
| `leyyo.broker.kafka.missing-brokers`    | Give at least one broker                                                                                                  |
| `leyyo.broker.kafka.schema-id-unframed` | The schema id of a message does not fit the Confluent wire format                                                         |

## Literals

The package defines no literals.

<!-- lists:end -->
