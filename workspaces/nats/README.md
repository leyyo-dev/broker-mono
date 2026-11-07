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

                     ░██
                     ░██
░████████  ░██████░████████░███████
░██    ░██      ░██  ░██  ░██
░██    ░██ ░███████  ░██   ░███████
░██    ░██░██   ░██  ░██         ░██
░██    ░██ ░█████░██  ░████░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 broker
🟩 nats
🟩 jetstream

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/broker-nats

The NATS JetStream driver of the Leyyo broker, through the official nats.js client
(`@nats-io/transport-node`, `@nats-io/jetstream`). It is the only package that installs the client.
Plain NATS, without JetStream, is pub/sub and lives in leyyo/pubsub-mono.

```bash
npm install @leyyo/core @leyyo/broker @leyyo/broker-nats
```

```ts
NatsBroker.create('main').attach(); // NATS_SERVERS=host1:4222;host2:4222
NatsBroker.create('events').nats({ servers, token, concurrency: 10, ackWaitMs: 120_000 }).attach();
```

- `NATS_SERVERS` (`NatsConfig`) is read when the broker connects, unless `.nats({ servers })` gives
  them. The server runs with JetStream (`nats-server -js`).
- A topic is the subject of a stream of its own, kept on disk; the stream is named after the topic
  with `_` for its dots (`orders.order-created` → `orders_order-created`, `NatsBroker.streamOf`).
- A consumer group is a durable pull consumer of each stream (`orders-service.billing` →
  `orders-service_billing`). Every group gets every message; the instances of a group share them.
  A group keeps the settings it was created with, e.g. where it started.
- A broadcast group (`isBroadcast`) gets a consumer of its own, removed when it stops or five minutes
  after its instance is gone.
- `<topic>.dlq` is a stream too, so dead letters stay until they are read.
- `concurrency` (1 by default) is how many messages a consumer pulls at once; they are handled one
  after the other. `ackWaitMs` (60000 by default) is how long the server waits for an
  acknowledgement; a longer handler sends progress signals, so its message is not sent twice.
- NATS has no message key; the key travels in the `message-key` header. Every message gets a
  `Nats-Msg-Id`, which is `messaging.messageId` and lets JetStream drop a message sent twice.
- A received message also has `natsCall.stream` and `natsCall.sequence` in its context, next to
  the `messaging` fields of `@leyyo/core`.
