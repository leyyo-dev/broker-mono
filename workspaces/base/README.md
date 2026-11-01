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
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 broker
🟩 events

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/broker

The message broker base of the Leyyo platform for Node.js. A driver (`@leyyo/broker-kafka`, ...)
creates a named broker; this package gives every broker the same API.

```ts
import { brokers } from '@leyyo/broker';
import { KafkaBroker } from '@leyyo/broker-kafka';

KafkaBroker.create('main').attach(); // KAFKA_BROKERS, read when it connects at bootstrap

const main = brokers.get('main');
await main.publish('orders.order-created', { key: order.id, data: order, dataVersion: 2 });
await main.subscribe({
  topics: 'orders.order-created',
  purpose: 'invoice-generator', // group: <service>.invoice-generator
  handler: async (m) => {
    await invoices.create(m.data);
  },
});
```

- Topics are `<domain>.<event-name>` in kebab-case, never with a version; `dataVersion` travels in
  a header. Missing topics are created when first used.
- Headers `correlation-id`, `data-version` and `content-type` are written by the broker; a handler
  runs in a context with the message's correlation id.
- A failed message is tried again (`retries`, `retryDelayMs`; 3 and 1000 by default), then moved to
  `<topic>.dlq` with `dlq-error`, `dlq-attempts` and `dlq-topic` headers.
- `isBroadcast: true` gives every instance its own group, so every instance gets every message.
- `@leyyo/broker/testing` has `MemoryBroker` and `brokerSuite`, the tests every driver passes.
