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

 ░████████ ░███████ ░████████
░██    ░██░██    ░██░██    ░██
░██    ░██░██       ░██    ░██
░██   ░███░██    ░██░███   ░██
 ░█████░██ ░███████ ░██░█████
       ░██          ░██
 ░███████           ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 broker
🟩 gcp
🟩 pubsub

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/broker-gcp

The Google Cloud driver of the Leyyo broker: Pub/Sub topics and subscriptions, through
`@google-cloud/pubsub`. It is the only package that installs the library and re-exports it as
`pubsub`.

```bash
npm install @leyyo/core @leyyo/broker @leyyo/broker-gcp
```

```ts
GooglePubSubBroker.create('main').attach(); // project and credentials from the environment
GooglePubSubBroker.create('events').gcp({ projectId: 'acme', concurrency: 10 }).attach();
```

- A topic is a Pub/Sub topic of the same name; a consumer group is a subscription per topic,
  `<group>--<topic>` (`GooglePubSubBroker.subscriptionOf`). Every group gets every message; the
  instances of a group share them. A topic name starts with a letter, as Pub/Sub wants.
- Delivery is ordered by default: a message's key is its ordering key (the topic without a key),
  so messages of one key keep their order, as with Kafka. `ordering: false` gives more throughput,
  no order.
- A broadcast group (`isBroadcast`) gets subscriptions that are removed when it stops, or a day
  after its instance is gone.
- `<topic>.dlq` has a subscription of its own, so dead letters are kept (7 days, the most Pub/Sub
  allows).
- A subscription gets the messages published after it was created: `fromBeginning` has nothing to
  replay.
- `concurrency` (1 by default) is how many messages a consumer takes at once; they are handled one
  after the other. The library extends the deadline of a message while its handler runs.
- The headers travel as attributes, the key as `message-key`; the Pub/Sub message id is
  `messaging.messageId`. `PUBSUB_EMULATOR_HOST` points the library at the emulator.
