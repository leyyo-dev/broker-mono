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
- A failed message is tried again (`retries`, 3 by default), then moved to `<topic>.dlq` with
  `dlq-error`, `dlq-attempts` and `dlq-topic` headers. The wait doubles with every try, from
  `retryDelayMs` (1000) up to `retryMaxDelayMs` (30000): 1 s, 2 s, 4 s... Data that does not pass
  its `@Input` is not tried again.
- `isBroadcast: true` gives every instance its own group, so every instance gets every message.
- Every message runs in an `event` context with the `messaging` fields of `@leyyo/core`: `system`
  (the driver), `destination` (the topic), `group`, `messageId` (when the driver has one) and
  `attempt`. A driver adds only what it alone has (`kafkaCall` of `@leyyo/broker-kafka`).
- `@leyyo/broker/testing` has `MemoryBroker` and `brokerSuite`, the tests every driver passes.

## Listeners and producers

The event side of controllers and remotes: classes whose methods handle or publish events.

```ts
import { Input } from '@leyyo/core';
import {
  Listener,
  OnEvent,
  Producer,
  Publish,
  published,
  type ProduceOptions,
} from '@leyyo/broker';

@Listener({ purpose: 'billing' }) // group: <service>.billing; OrderListener → order without it
export class OrderListener {
  @OnEvent('orders.order-created')
  @Input(OrderCreatedDto)
  async created(data: OrderCreatedDto, ctx: HandlerContext): Promise<void> {
    const { key } = ctx.get(EVENT_MESSAGE);
    await invoices.create(data);
  }
}

@Producer() // broker: `default`, or `@Producer({ broker: 'main' })`
export class OrderProducer {
  @Publish('orders.order-created', { dataVersion: 2 })
  @Input(OrderCreatedDto)
  created(data: OrderCreatedDto, options?: ProduceOptions): Promise<void> {
    return published(data, options); // replaced by @Producer
  }
}
```

- Both are injectable; their stereotypes are `listener` and `producer`.
- The methods of a listener share one subscription; `@Listener` takes the broker, the purpose,
  `isBroadcast`, `fromBeginning`, `retries`, `retryDelayMs` and `retryMaxDelayMs`. They are subscribed at bootstrap,
  after the brokers open, and stopped at shutdown.
- A listener method runs through the handler pipeline of `@leyyo/core` in the event context of its
  message: middleware, `@Input`, duration limits. The message itself is only in the handler
  context (`ctx.get(EVENT_MESSAGE)`), never in the async local storage. Data that does not pass `@Input` goes to the dead letters
  without retries.
- A producer method checks its data with `@Input` before it is sent; a `ValidationError` sends
  nothing.

## Health and metrics

When the application has imported `@leyyo/app-infra`, `BrokerHost` gives every broker a
non-critical health check, `broker-<name>` (`Broker.ping`: whether the connection is open), and
`brokerMetrics` measures the messages on the metrics endpoint:

| Metric                            | Labels                          |
| --------------------------------- | ------------------------------- |
| `broker_messages_published_total` | `connection`, `topic`           |
| `broker_messages_consumed_total`  | `connection`, `topic`, `result` |
| `broker_message_duration_seconds` | `connection`, `topic`           |

`result` is `ok` (first try), `retried`, `dead-letter`, or `dropped` (a dead letter that failed).
The duration covers the retries. Without `@leyyo/app-infra` nothing is measured.
