# Use cases

The reasons behind features, written down when they were decided, so the examples, the tutorials
and the getting-started guide (Phase 6 of leyyo/common-mono's `todo.md`) can tell the story behind
each API. One section per feature: the situation, what NestJS does, what Leyyo offers, and what it
brings to a team.

## One API over six brokers

**Situation.** A company runs Kafka in one data centre, RabbitMQ in an older product, and a cloud
broker (SNS and SQS, Pub/Sub, Service Bus) where a team was moved to the cloud. Each team learns a
different client, a different way to retry and a different way to keep failed messages.

**In NestJS.** `@nestjs/microservices` has Kafka, RabbitMQ, NATS (core, not JetStream), Redis and
MQTT transports. NATS JetStream, SNS and SQS, Google Pub/Sub and Azure Service Bus need community
transports (each with its own options and its own behaviour on failure) or a client written by
hand. The transports differ in what they offer: Kafka has no dead letters at all.

**What Leyyo offers.** One base, `BrokerBase`, and a driver per system: `BrokerKafka` (Redpanda
too), `BrokerRabbitmq`, `BrokerNats` (JetStream), `BrokerAws` (SNS and SQS), `BrokerGcp`
(Pub/Sub) and `BrokerAzure` (Service Bus). Code written against `brokers.get(...)` does not change
when the driver does.

```ts
import { brokers } from '@leyyo/broker';
import { BROKER_KAFKA_CONFIG, BrokerKafka } from '@leyyo/broker-kafka';

BrokerKafka.configure(BROKER_KAFKA_CONFIG); // BROKER_KAFKA_*, read at bootstrap

await brokers.get('main').publish('orders.order-created', { key: order.id, data: order });
```

**What it brings.**

- One way to publish, subscribe, retry and replay, whatever the company runs.
- Moving a service from RabbitMQ to Kafka changes one setup line, not every handler.
- Every driver passes the same shared suite (`brokerSuite` of `@leyyo/broker/testing`), so the
  behaviour promised here is tested on each of them.
- `BrokerAws` and `BrokerAzure` are built and pass the suite on their emulators or not yet at all:
  they have not run against a real account (todo [3], `acc`).

## The same retries and dead letters on every broker

**Situation.** A handler fails because a downstream service is down. The message should be tried
again a few times with a growing wait, then put aside where an operator can find it, and put back
once the cause is fixed.

**In NestJS.** Retries and dead letters are up to the transport. With RabbitMQ a team configures a
dead letter exchange by hand (golevelup's `@golevelup/nestjs-rabbitmq` helps); the Kafka transport
has no dead letter topic, so teams write their own catch-and-republish. Putting the messages back
is a script nobody shares.

**What Leyyo offers.** Every driver retries a failed message (`retries`, 3 by default) with a
doubling wait (`retryDelayMs` 1000 up to `retryMaxDelayMs` 30000), then moves it to `<topic>.dlq`
with `dlq-error`, `dlq-attempts` and `dlq-topic` headers. `broker.replay(topic, { limit, idleMs })`
moves the dead letters back, also as a task:

```bash
leyyo run broker.replay orders.order-created --limit 500
```

**What it brings.**

- The same dead letter topic name and headers on Kafka, RabbitMQ, NATS, SQS, Pub/Sub and Service
  Bus; a runbook written once works everywhere.
- Data that fails `@Input` goes to the dead letters at once, without useless retries.
- A dead letter keeps no credentials: the headers the logger masks (`authorization`, `cookie`,
  ...) are dropped.
- A replay sends each message before it leaves the dead letters: a stop sends it twice, never
  loses it; a second replay moves only what came since.

## Handler timeout, abort signal and grace

**Situation.** A handler calls a slow service and hangs. The message is neither done nor failed,
the consumer's slot is taken, and on Kafka the poll interval passes and the group rebalances.

**In NestJS.** A message handler has no time limit and no cancellation signal; a team wraps
handlers in its own `Promise.race`, which leaves the hung work running next to the retry.

**What Leyyo offers.** One try takes at most `handlerTimeoutMs` (60000 by default). Then the try's
`message.signal` is aborted with `HandlerTimeoutError`, and the broker waits `handlerGraceMs` (5 %
of the timeout, at least 1 s) for the handler to end. A handler that does not end is logged and is
not tried again in the process, so two tries of one message never run side by side.

```ts
await broker.subscribe({
  topics: 'orders.order-created',
  purpose: 'invoice-generator',
  handler: async (message) => {
    const answer = await fetch(url, { signal: message.signal });
    message.signal.throwIfAborted();
    await invoices.create(await answer.json());
  },
});
```

**What it brings.**

- A hung handler is found and logged, never silent.
- Work started by the handler (a `fetch`, a driver call) is told to stop.
- Where the server lends a message for a while (SQS visibility, NATS `working()`, a RabbitMQ
  channel), a lease that cannot be kept aborts the handler too (fencing), so it never runs next to
  the consumer that has the message now.

**Why it is shaped this way.** A promise cannot be cancelled, so the base cannot kill a handler;
it can only tell it and refuse to start a second try beside it. The grace is 5 % rather than 10 %
because 10 % would push the defaults (4 tries of 60 s) past Kafka's poll interval of 300 s.

## Correlation, data version and baggage in headers

**Situation.** A request enters the gateway, an order is created, an event is published, and a
consumer fails three services later. The logs of the consumer must show the same correlation id as
the request. The payload of the event changed shape last month, and the consumer must know which
shape it got.

**In NestJS.** Nothing carries the correlation id over a transport; teams add it to every payload
or header by hand, and read it back into their logger in every handler. OpenTelemetry
instrumentation can carry trace context, not the application's own fields. A version is usually
put into the topic name (`orders.created.v2`).

**What Leyyo offers.** `publish` writes `correlation-id`, `data-version` and `content-type`
headers, and the W3C `baggage` header with the context fields marked `propagate`. Every received
message runs in an `event` context with that correlation id and the `messaging` fields (driver,
topic, group, message id, attempt). The baggage is taken only when the broker trusts it
(`propagation.fromInbound`: the broker's own setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by default); `isBaggageTrusted`, `PROPAGATION_TRUSTED_KINDS=event`).

```ts
await main.publish('orders.order-created', { key: order.id, data: order, dataVersion: 2 });
```

**What it brings.**

- Logs of the publisher and the consumer join on one correlation id with no code in handlers.
- Topics stay `<domain>.<event-name>` without a version; consumers branch on `dataVersion` and may
  support two versions at once during a change.
- A message with an invalid `data-version` goes to the dead letters untried
  (`BrokerDataVersionInvalidError`) instead of crashing a handler or being lost.
- Baggage from an untrusted publisher cannot set fields of the consumer's context.

## Broadcast groups, one per pod

**Situation.** Every pod keeps a local cache of prices. When a price changes, every pod must hear
it, not just one of the group.

**In NestJS.** The Kafka transport takes one `groupId`; a broadcast needs a group name built from
the host name by hand, and someone must remember to clean up groups of dead pods.

**What Leyyo offers.** `isBroadcast: true` gives every instance its own group,
`<service>.<purpose>.<instance>`, with the pod's `HOSTNAME` as the instance.

```ts
@Listener({ purpose: 'clear-local-cache', isBroadcast: true })
export class PriceCacheListener {
  @OnEvent('prices.price-changed')
  async changed(data: PriceChangedDto): Promise<void> {
    priceCache.delete(data.id);
  }
}
```

**What it brings.**

- Shared and broadcast consumers are one flag apart, with group names that follow one rule.
- `waitsForAssignment: true` lets `subscribe` answer once Kafka assigned the partitions, so a
  test or a startup step does not miss the first messages.

## Listeners and producers through the handler pipeline

**Situation.** Event handlers need the same things as HTTP handlers: input validation, middleware,
authentication of the caller.

**In NestJS.** `@EventPattern` handlers go through pipes, guards and interceptors, but the message
context and the transport's headers are reached through transport-specific objects
(`KafkaContext`, `RmqContext`), and a producer is a `ClientProxy` with no validation of what it
sends.

**What Leyyo offers.** `@Listener` / `@OnEvent` and `@Producer` / `@Publish` run through the same
handler pipeline of `@leyyo/core` as HTTP: middleware, `@Input`, duration limits. The headers are
the call's request, so `@Authenticate` of `@leyyo/security` verifies a token a publisher sent.

```ts
@Producer()
export class OrderProducer {
  @Publish('orders.order-created', { dataVersion: 2 })
  @Input(OrderCreatedDto)
  created(data: OrderCreatedDto, options?: ProduceOptions): Promise<void> {
    return published(data, options); // replaced by @Producer
  }
}
```

**What it brings.**

- A producer checks its data before it is sent; a `ValidationError` sends nothing.
- The message reaches a handler as `ctx.get(EVENT_MESSAGE)` on every driver, the same object.
- In a task of `leyyo run` the producers work but no listener subscribes, so a one-off job does
  not start eating messages.

## Optional brokers

**Situation.** An audit broker is down. The service could still take orders without it, but it
does not start at all, and a restart loop takes the whole service down.

**In NestJS.** A microservice client or a connected transport that fails at bootstrap fails the
application; making it optional means catching the error and writing reconnect logic by hand.

**What Leyyo offers.** `.optional()` on the setup. Such a broker is logged once as down, tried
again in the background, and its publishes fail at once with `BrokerUnavailableError` until it is
back. Its listeners subscribe once it is back.

```ts
BrokerKafka.named('audit').configure(BROKER_KAFKA_CONFIG).optional();
```

**What it brings.**

- The service starts and serves what does not need the broker.
- Callers fail fast instead of waiting on a dead connection.
- The health check shows `required: false`, and `usedBy` lists the `@Listener` and `@Producer`
  classes that need it, so an operator knows what is degraded.
- Throttling, timeouts and refused credentials fail one call only and do not mark the broker down.

## Pausing readers from the hub on every pod

**Situation.** A downstream database is being migrated. For an hour, the consumers of
`orders.order-created` must stop on every pod, then start again, without a deploy.

**In NestJS.** There is no remote pause. Teams scale the deployment to zero (stopping everything
else the pod does) or add a feature flag to every handler.

**What Leyyo offers.** With `MESSAGING_COMMANDS=broker`, the readers take `broker.pause-reader` and
`broker.resume-reader` from the hub of `@leyyo/core`. A command names readers by service, pod,
source, topic and group. A pod that starts while a pause holds starts paused.

**What it brings.**

- One command pauses a topic's consumers across every pod; the messages wait in the broker.
- The new state goes up as `broker.endpoint-paused` / `broker.endpoint-resumed` with the command's
  `reason` and `by`, so it is clear who paused what and why.
- A resume that fails leaves the reader paused for the next resume; the others still resume.

## Endpoint reports and topic policies

**Situation.** Nobody knows which services read `orders.order-created`, and a new service starts
reading a topic it was never meant to see.

**In NestJS.** There is no inventory of consumers and producers; teams keep a wiki page.

**What Leyyo offers.** Every consumer and producer reports itself (`broker.endpoint-declared`,
`broker.endpoint-observed`, and `broker.endpoint-assigned` with the Kafka partitions) through the
hooks and the hub. A topic may be given by its `MessagingPolicy`, which the owner keeps in its
types package:

```ts
export const OrderCreated = {
  target: 'orders.order-created',
  owner: 'order-service',
  access: { readers: ['billing-service', 'mail-service'] },
  category: 'order',
} as const satisfies MessagingPolicy;

@OnEvent(OrderCreated)
```

**What it brings.**

- A live map of who reads and writes each topic, built by the services themselves.
- A consumer outside the policy fails at start with `leyyo.core.messaging.not-allowed`; a
  publisher outside it is warned, so topics in use keep working.

## The hook transport over a broker

**Situation.** Leyyo's hooks (a source opened, a scheduler's job ran, a pause command) must reach
a central server and every pod, and some of them ask a question and wait for an answer.

**In NestJS.** There is no such protocol; request/reply exists in `@nestjs/microservices`
(`@MessagePattern` and `send`), but a platform-wide event channel is built by hand.

**What Leyyo offers.** `brokerHookTransport(broker)` carries every Leyyo hook on its own
`leyyo.{channel}` topics: `send`, `consume` in `shared` or `broadcast` mode, and `request`,
answered by `brokerHookReplier(broker).answer(channel, handler)` with a `HookReply`.

```ts
brokers.hook(brokerHookTransport(brokers.get('bus')), { digestKey: { id: 'k1', secret } });
```

**What it brings.**

- Hooks of every area (sql, scheduler, queue, ...) travel on the broker the company already runs.
- The `leyyo.` topics are refused by the public `publish` and `subscribe`, so application code
  cannot write into them by mistake.
- Secret config fields go out only as an HMAC digest.

**Why it is shaped this way.** Request/reply is offered only on the hook transport, not on
`publish`: application events are fire-and-forget by design. Nest's `@MessagePattern` is ahead
here for teams that want request/reply between services over a broker.

## Stop running handlers on shutdown (planned, todo [5])

**Situation.** A pod is told to stop. Its handlers are in the middle of their work; the drain
should tell them to stop, not wait out the full handler timeout.

**In NestJS.** `enableShutdownHooks` closes the transports; running handlers are not told.

**What is planned.** Today `close()` aborts only the waits between tries, not the running try, and
the AWS batch loop finishes the rest of a batch. The plan is to abort the running handlers' signals
on shutdown, so a drain is as short as the handlers allow.

## At parity with NestJS

- Kafka (and Redpanda) and RabbitMQ publish and subscribe, consumer groups and named connections
  (`brokers.get(name)`, like `ClientsModule`).
- Prometheus metrics (`broker_messages_published_total`, `broker_messages_consumed_total`,
  `broker_message_duration_seconds`): Nest has them through `@willsoto/nestjs-prometheus` and code
  per handler; Leyyo measures them with no code once `@leyyo/app-infra` is imported.
- Health checks per broker (`broker-<name>` on `/infra/ready`): Nest has `@nestjs/terminus`
  indicators for some transports; Leyyo asks each server one cheap question.
- A memory broker (`BrokerMemory`) for tests.
