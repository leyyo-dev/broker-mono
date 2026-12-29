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

BrokerKafka.configure(BROKER_KAFKA_CONFIG); // BROKER_KAFKA_*, checked when the start loads the config

await brokers.get('main').publish('orders.order-created', { key: order.id, data: order });
```

**What it brings.**

- One way to publish, subscribe, retry and replay, whatever the company runs.
- Moving a service from RabbitMQ to Kafka changes one setup line, not every handler.
- Every driver passes the same shared suite (`brokerSuite` of `@leyyo/broker-testing`), so the
  behaviour promised here is tested on each of them.
- `BrokerAws` and `BrokerAzure` are built and pass the suite on their emulators or not yet at all:
  they have not run against a real account (todo [3], `acc`).

**broker-u15** broker-t171, broker-t173, broker-t208, broker-t211, broker-t249, broker-t250, broker-t228, broker-t231, broker-t35, broker-t36, broker-t189, broker-t190, broker-t69, broker-t70

**broker-e263** broker-t174, broker-t33, broker-t34, broker-t188, broker-t68

**broker-d264** broker-t207, broker-t232, broker-t32, broker-t38, broker-t186, broker-t193, broker-t248, broker-t65, broker-t66, broker-t73

## The same retries and dead letters on every broker

**Situation.** A handler fails because a downstream service is down. The message should be tried
again a few times with a growing wait, then put aside where an operator can find it, and put back
once the cause is fixed.

**In NestJS.** `@Retry` of `@nestjs/resilience` runs a failed message handler again in the
process, when it is on the handler itself: 3 attempts by default, with a wait that doubles from
200 ms up to 30 s. Dead letters of a consumer are up to the transport: with RabbitMQ a team
configures a dead letter exchange by hand (golevelup's `@golevelup/nestjs-rabbitmq` helps); the
Kafka transport has no dead letter topic, so teams write their own catch-and-republish.
`@nestjs/outbox` has a dead letter table with `requeue` for the messages of its own relay, not
for a message read from a broker.

**What Leyyo offers.** Every driver retries a failed message (`retries`, 3 by default) with a
doubling wait (`retryDelayMs` 1000 up to `retryMaxDelayMs` 30000), then moves it to `<topic>.dlq`
with `dlq-error` (the FQN of the error class, so `findByFqn` revives it), `dlq-attempts` and
`dlq-topic` headers. `broker.replay(topic, { limit, idleMs })`
moves the dead letters back, also as a task:

```bash
leyyo run broker.replay orders.order-created --limit 500
```

**What it brings.**

- The same dead letter topic name and headers on Kafka, RabbitMQ, NATS, SQS, Pub/Sub and Service
  Bus; a runbook written once works everywhere.
- The retries are on for every handler and end in the dead letters on every broker; `@Retry` is
  written on each handler and ends in whatever the transport does with a failed message.
- Data that fails `@Input` goes to the dead letters at once. Skipping the useless retries is at
  parity: `@Retry` does not repeat an error with a 4xx status either (except 408 and 429).
- A dead letter keeps no credentials: the headers the logger masks (`authorization`, `cookie`,
  ...) are dropped.
- A replay sends each message before it leaves the dead letters: a stop sends it twice, never
  loses it; a second replay moves only what came since.

**broker-u16** broker-t117, broker-t180, broker-t175, broker-t177, broker-t287

**broker-e265** broker-t118, broker-t179, broker-t101, broker-t255, broker-t256, broker-t41

**broker-d266** broker-t176, broker-t178, broker-t100, broker-t181, broker-t258

## Handler timeout, abort signal and grace

**Situation.** A handler calls a slow service and hangs. The message is neither done nor failed,
the consumer's slot is taken, and on Kafka the poll interval passes and the group rebalances.

**In NestJS.** `@Timeout` of `@nestjs/resilience` gives each attempt of a message handler a time
budget, and `@Signal()` hands the handler the attempt's `AbortSignal`, aborted when the budget
ends. A handler that ignores the signal keeps running in the background and its result is
dropped; `@Timeout` has no grace period to wait for it, so with `@Retry` the next attempt runs
beside it. A handler without the decorator, on itself or its class, has no limit.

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

- Every handler has a limit without a decorator, so a hung one nobody thought of is found and
  logged too.
- Two tries of one message never run side by side in the process, also when a handler ignores its
  signal.
- Work started by the handler (a `fetch`, a driver call) is told to stop; at parity with
  `@Timeout` and `@Signal()`.
- Where the server lends a message for a while (SQS visibility, NATS `working()`, a RabbitMQ
  channel), a lease that cannot be kept aborts the handler too (fencing), so it never runs next to
  the consumer that has the message now.

**Why it is shaped this way.** A promise cannot be cancelled, so the base cannot kill a handler;
it can only tell it and refuse to start a second try beside it. The grace is 5 % rather than 10 %
because 10 % would push the defaults (4 tries of 60 s) past Kafka's poll interval of 300 s.

**broker-u17** broker-t99, broker-t106

**broker-e267** broker-t105, broker-t108, broker-t61, broker-t235, broker-t262, broker-t201, broker-t215

**broker-d268** broker-t107, broker-t214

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
- Topics stay `<domain>.<event-name>`; consumers branch on `dataVersion` and may support two
  versions at once during a change. Only a change they cannot read side by side moves to a topic
  ending in `v2`, `v3`, ...; a misplaced version segment (`v1`, not at the end) is warned about.
- A message with an invalid `data-version` goes to the dead letters untried
  (`BrokerDataVersionInvalidError`) instead of crashing a handler or being lost.
- Baggage from an untrusted publisher cannot set fields of the consumer's context.

**broker-u18** broker-t115, broker-t121, broker-t123, broker-t127

**broker-e269** broker-t102, broker-t128, broker-t129, broker-t203, broker-t221

**broker-d270** broker-t113, broker-t210, broker-t230

**broker-e473** broker-t472 — a topic that ends with `v2`, `v3`, ... passes without a warning, its `.dlq` too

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

**broker-u19** broker-t116, broker-t152, broker-t45

**broker-e271** broker-t47, broker-t48, broker-t75

**broker-d272** broker-t50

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

**broker-u20** broker-t115, broker-t122, broker-t123, broker-t131, broker-t93

**broker-e273** broker-t119, broker-t125, broker-t94

**broker-d274** broker-t124, broker-t126, broker-t120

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

**broker-u21** broker-t130

**broker-e275** broker-t132, broker-t138, broker-t55, broker-t58, broker-t216

**broker-e303** broker-t300, broker-t301, broker-t302 — the check also tells whether the consumers of the pod still take messages, and how far behind they are where the driver reads it cheaply; a dead consumer turns the service DEGRADED, a paused one does not

## Pausing readers from the hub on every pod

**Situation.** A downstream database is being migrated. For an hour, the consumers of
`orders.order-created` must stop on every pod, then start again, without a deploy.

**In NestJS.** There is no remote pause. Teams scale the deployment to zero (stopping everything
else the pod does) or add a feature flag to every handler.

**What Leyyo offers.** With `HUB_MESSAGING_COMMANDS=broker`, the readers take `broker.pause-reader` and
`broker.resume-reader` from the hub of `@leyyo/core`. A command names readers by service, pod,
source, topic and group. A pod that starts while a pause holds starts paused. A pause stops the
consumer like a stop: the signals of its running handlers abort and their messages come again
from the broker.

**What it brings.**

- One command pauses a topic's consumers across every pod; the messages wait in the broker.
- The new state goes up as `broker.endpoint-paused` / `broker.endpoint-resumed` with the command's
  `reason` and `by`, so it is clear who paused what and why.
- A resume that fails leaves the reader paused for the next resume; the others still resume.

**broker-u22** broker-t165

**broker-e276** broker-t95, broker-t97, broker-t98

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

**broker-u23** broker-t163, broker-t204

**broker-d277** broker-t164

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
- The events of the connections that open before the hook broker wait for it and leave in order;
  the ones after it closed are dropped quietly, so a start and a stop log no failed hook.

**Why it is shaped this way.** Request/reply is offered only on the hook transport, not on
`publish`: application events are fire-and-forget by design. Nest's `@MessagePattern` is ahead
here for teams that want request/reply between services over a broker.

**broker-u24** broker-t141, broker-t145, broker-t146, broker-t147, broker-t153, broker-t354

**broker-e278** broker-t142, broker-t148, broker-t151, broker-t152, broker-t156, broker-t160, broker-t104

**broker-d279** broker-t161, broker-t159, broker-t162

## A time limit on every call to the server

**Situation.** A network partition leaves the broker's server reachable but silent. A publish
waits forever, the start of a consumer never ends, and a pod that is told to stop hangs on the
close of its connection until Kubernetes kills it.

**In NestJS.** The transports leave the limit to their client library: kafkajs gives each request
30 s by default (`requestTimeout`) and tries it again, and the RabbitMQ transport sets no limit on a
publish. The caller may put one on the observable of `emit` (`timeout` of rxjs), call by call.
`gracePeriod` (10 s) limits how long a closing server waits for its running handlers, not the close
of the connection itself.

**What Leyyo offers.** Every call of a driver (the open, a publish, the start of a consumer, the
health check, the close) takes at most `callTimeoutMs` (120000 by default; 0 turns the limit off).
Past it the call fails with `BrokerTimeoutError` (504) and the connection stays up; a consumer
that starts after its call timed out is stopped at once, and a close that never ends is given up
with one warning.

**What it brings.**

- A silent server costs one call its time limit, not the whole pod: one option for every call and
  every broker, instead of a setting per client library.
- Startup and shutdown have an upper bound a team can count on.
- A late answer cannot leave a consumer running that nobody waits for.

**broker-u25** broker-t133, broker-t136, broker-t139

**broker-e280** broker-t134, broker-t137, broker-t140, broker-t60, broker-t261

## Connections that come back by themselves

**Situation.** The broker's server restarts during a deploy, or the cloud removes an idle
subscription. The service should pick up where it was, without a restart of its pods.

**In NestJS.** The Kafka and RabbitMQ transports come back by themselves too: kafkajs retries, and
the RabbitMQ transport connects through `amqp-connection-manager`, without end by default, and sets
its queue and consumer up again when the server cancels the consumer. The microservices package has
no transport for JetStream, SQS, Pub/Sub or Service Bus; those are a custom strategy's work.

**What Leyyo offers.** A lost connection is opened again with waits that double from 1 s up to
30 s, spread by 20 % so the pods do not come back at once. A NATS consumer removed on the server,
a Pub/Sub subscription the server ended, a Service Bus broadcast subscription deleted on idle and
an SQS broadcast queue removed under its consumer are created again with their consumers.

**What it brings.**

- A restart of the server is a pause in the logs, not an incident; at parity on Kafka and
  RabbitMQ, the same on every other broker.
- The pods do not storm the server together when it comes back.
- A stop is never mistaken for a lost connection: it opens nothing again.

**broker-u26** broker-t182, broker-t222, broker-t244, broker-t196

**broker-e281** broker-t197, broker-t75, broker-t54, broker-t245

## Connection fields a change while running cannot touch

**Situation.** The config of a running service changes (a new value from the config server). A
new retry count should apply to the next message; a new list of servers must not swap the
connection under the running consumers.

**In NestJS.** The transport options are read once at bootstrap; changing anything means a
restart.

**What Leyyo offers.** Each driver marks its connection fields `@Sealed` (Kafka's `brokers`,
`clientId` and `ssl`, the endpoint and credentials of AWS, ...). A change while running never
touches them; the tuning fields (retries, waits, timeouts) stay open and apply to the next call.

**What it brings.**

- Retries and timeouts are tuned without a deploy.
- A wrong value pushed while running cannot cut every pod off its broker.

**broker-u27** broker-t213, broker-t254, broker-t233, broker-t40, broker-t195, broker-t76

## Stop running handlers on shutdown

**Situation.** A pod is told to stop. Its handlers are in the middle of their work; the drain
should tell them to stop, not wait out the full handler timeout.

**In NestJS.** With `enableShutdownHooks` the transports close: Kafka waits for the handlers in
flight up to `gracePeriod` (10 s), the others do so with `gracefulShutdown: true`. The handlers are
not told, so each wait lasts until they end or the period does.

**What Leyyo offers.** A stop of a subscription, a pause and `close()` abort the `message.signal`
of the running tries with `BrokerUnavailableError` (`op: 'stop'`). Such a try is not tried again
in the process and never goes to the dead letters: the message fails back to the driver and comes
again. The messages a driver holds but has not begun are given back at once: the rest of an SQS or
Service Bus batch, a NATS message waiting for a slot (`nak`), the Pub/Sub messages queued behind
the one in hand (`nack`).

**What it brings.**

- A drain is as short as the handlers allow; a handler that ignores its signal is still waited for
  up to its timeout.
- A stop never sends a message to the dead letters, nor loses one.
- The handler that stops its own subscription or closes its own broker keeps its signal.

**broker-u28** broker-t284, broker-t286, broker-t288, broker-t289, broker-t290

**broker-e282** broker-t101, broker-t285

## A publish-only service opens its broker on its first publish

**Situation.** A service only publishes: an API that sends `orders.order-created` and listens to
nothing. Its pods start often (autoscaling, deploys), and every start connects to Kafka and loads
the Confluent client, a native module, though many pods never publish before they are replaced. A
CLI task of the same image pays the same to send one message.

**In NestJS.** A `ClientKafka` (or `ClientProxy`) connects in `onApplicationBootstrap` when the
code calls `connect()`, else on its first `emit`; the transport package is imported with the
module either way. Whether it connects early or late is decided per client in code.

**What Leyyo offers.** A broker with a listener opens at bootstrap; any other opens on its first
publish. Its config is still checked by the start, with every other section and before any
broker opens, so a missing or wrong value stops the start. The
driver loads its library only when the broker opens, and the cloud drivers keep their SDKs out of
the main entry (`@leyyo/broker-aws/sdk`). `.configure({ eager: true })`, `BROKER_KAFKA_EAGER` or
`BROKER_EAGER` opens it at bootstrap again where that matters more.

```ts
BrokerKafka.configure(BROKER_KAFKA_CONFIG); // checked at start, opened by the first publish

await brokers.get('main').publish('orders.order-created', { key: order.id, data: order });
```

**What it brings.**

- A pod that never publishes never connects nor loads the client; the start is shorter.
- Readiness is `UP` (`connection: 'idle'`) until the first publish, so a broker nobody used yet
  never takes a pod out of traffic.
- Concurrent first publishes share one connect. A first `subscribe`, `ensureTopics` or `replay`
  opens the broker the same way.
- A first open that fails costs one call: a required broker fails it with `BrokerUnavailableError`
  and tries again on its next use; an optional one is marked down, fails its calls at once and is
  opened again in the background.
- The cost moves to the first publish: it pays the connect and the load, and a wrong secret or an
  unreachable server shows there, not at start. `BROKER_EAGER=true` brings the start-time check
  back without a code change.
- A listener on a driver that only publishes is a developer error at start, not a silent consumer
  that never runs.
- The memory broker of the tests (`BrokerMemory`) opens at bootstrap, as it loads nothing: a test
  finds it open right after the start. `eager: false` or `BROKER_EAGER=false` leaves it for
  its first use, to test the lazy path.
- `connectionScope` (`process`, `request`) is in the options already, so a driver that opens a
  client per request on an edge runtime comes later without changing the API; the open on the first
  publish stays as it is. A broker of the `request` scope never opens at start (also the memory
  broker, which opens at start by default), a pulled listener on one stops the start, and a direct
  `subscribe` in pull mode on one throws; a pushed listener or consumer is allowed.
- A broker attached inside a bootstrap hook (2026-12-23, record-39): a service that reads the
  address of a tenant's broker from its own store attaches it in a bootstrap hook, after
  `BrokerHost` ran. In NestJS a client registered after the module's `onApplicationBootstrap` is
  connected by hand. Here the host takes it in as it is attached: it is known to `connections`
  and has its health check at once, its config is read, the `@Listener` and `@Producer` classes
  that name it are prepared and declared as for a broker attached in time (its listeners open it
  at start and subscribe at serve), its payload check is told of its events, and an eager one
  opens once. A wrong config, a failing open or a refused declaration stops the start with its
  own error (`BrokerHost.connectLate`, at `ready` and `verify`); the shutdown stops its consumers
  and closes it. `@OnBootstrap({ before: [BrokerHost] })` is not needed (it works too). A broker
  attached while the application runs joins the same way, with a failure logged as an error
  (`A broker attached after the start failed`); it has no `@Listener` class, since a listener or
  a producer whose broker is still not attached at `verify` stops the start
  (`leyyo.broker.not-found`), as before.

**broker-u327** test-t150, test-t158, test-t151, broker-t320, test-t165, broker-t322, broker-t324, broker-t325, broker-t330, test-t152, broker-t332, broker-t333, broker-t334, broker-t533, broker-t534, broker-t535, broker-t536, broker-t537, broker-t538, broker-t539, broker-t540, broker-t541, broker-t542

**broker-d363** broker-t361 — `connectionScope: 'request'` on a driver that runs `process` only:
refused at attach, or at start when the options come from a config, never ignored.

**broker-e364** broker-t362 — A driver that lists `request` in its `connectionScopes` runs per
request, and a broker of that scope still opens on its first publish.

**broker-d365** broker-t362 — `eager` with `connectionScope: 'request'`: refused
(`leyyo.broker.eager-request`), the option at attach, its driver's key at start, or
`BROKER_EAGER=true` at start; never ignored.

**broker-d366** broker-t362 — A pulled listener on a broker of the request scope: the start fails
(`leyyo.broker.request-inbound`), also for a listener that is held back or lazy.

**broker-d367** broker-t362 — A direct `subscribe` in pull mode on a broker of the request scope:
refused (`leyyo.broker.request-inbound`); a consumer in push mode is allowed.

**broker-e368** broker-t362 — A driver that opens at start by default (the memory driver) never
opens at start under the request scope.

## Web pods and worker pods from one image

**Situation.** One service image holds the HTTP API and the event listeners. The team wants web
pods that only serve requests (and publish) and worker pods that take the messages, scaled apart,
without building two images or two entry points.

**In NestJS.** The microservice transports are started by `connectMicroservice` and
`startAllMicroservices` in `main.ts`; a second role means a second bootstrap file, or an
environment check around those calls written by hand. A Kafka consumer of the web pods would join
the group and take its share of the partitions.

**What Leyyo offers.** `BROKER_LISTENERS=off` on the web pods (or `BROKER_KAFKA_LISTENERS=off`,
`.configure({ listeners: false })` for one broker). The listeners are compiled and checked at
bootstrap but not subscribed, logged once at `info`, and listed as `held` in the broker's health
check. The broker then opens only for a publish. `listeners.start(broker?)` subscribes them later,
from a command or a hub message, when a pod should take messages after all.

```bash
# web pods
BROKER_LISTENERS=off
# worker pods: nothing to set, the listeners subscribe at bootstrap
```

**What it brings.**

- One image, one `main.ts`; the role of a pod is one environment variable of its deployment.
- Web pods never join a consumer group, so the workers keep every partition.
- An operator sees on `/infra/ready` which listeners a pod holds back.
- A wrong listener is still caught at start on every pod, held back or not.

**broker-u328** test-t163, test-t164

## A rarely used listener loaded on its first message

**Situation.** A service listens to a dozen topics. One of them, a monthly report request, is
handled by a heavy class that pulls in a PDF library and a large template set. Every pod imports
that class at start and keeps it in memory, although the event comes a few times a month, and a
cold start pays its import every time.

**In NestJS.** A consumer is a method of a controller or provider found by the module graph at
start (`@EventPattern`, `@MessagePattern`), so its class and its imports load with the module.
`LazyModuleLoader` loads a module on demand, but only from code that calls it; a message handler
cannot be declared without its class, so the team either keeps the class eager or writes a thin
handler that loads the heavy module by hand, with its own retry when that load fails.

**What Leyyo offers.** `listeners.lazy('velo.reports.ReportListener', { topics:
['reports.report-asked'] })` declares the listener by the FQN of its class, an entry of a unit. The
consumer subscribes at bootstrap with the declared topics and options, so the group and its
partitions are there from the start; the class is imported only when the first message comes,
once, shared by the messages that arrive together. An FQN that no unit lists stops the start. A
load that fails is a failed try of that message: it is tried again and goes to `<topic>.dlq` like
any failure, and the consumer keeps running. The class declares nothing but `@Listener()` and its
`@OnEvent` methods, and a class whose topics differ from the declared ones fails its messages with
the topics named.

```ts
export const reportsUnit = defineUnit('velo.reports.ReportsUnit', {
  entries: { 'velo.reports.ReportListener': () => import('./report.listener.ts') },
});

listeners.lazy('velo.reports.ReportListener', { topics: ['reports.report-asked'], retries: 3 });
```

**What it brings.**

- A pod that never gets the event never loads the class; the cold start skips its import.
- No message is missed while the class is not loaded: the consumer is subscribed from the start.
- A typo in the FQN fails the start, not the first message weeks later.
- A broken module costs retries and a dead letter, never a stopped consumer.

**broker-u339** broker-t335, broker-t336, broker-t337, broker-t338

## One slow Kafka message holds only its own partition

**Situation.** A consumer reads six partitions of `orders.order-created`. On one partition a
message calls a payment provider that is slow today, and its retries take minutes. The other five
partitions have nothing to do with it, yet their lag grows: the Kafka client fetches only while no
message is in hand, so a handler that runs inside the client's callback holds every partition once
the few messages already fetched are done.

**In NestJS.** The Kafka transport runs each handler inside the client's `eachMessage`, so how
the partitions of a consumer wait for one another is the client's behaviour; a team that wants a
slow partition to hold only itself writes its own consumer loop around the client, with its own
pauses and commits.

**What Leyyo offers.** The Kafka driver reads with a partition reader of its own. The client's
`eachMessage` only queues a message on its partition, so the client keeps fetching; the reader
handles up to `concurrency` partitions at once, each in its order, and a message in hand or its
retries hold only its own partition. A partition with 100 messages waiting is paused and resumed
at 50. The next offset of a message is committed only once it is handled; a message given back
drops those queued behind it and is read again from its offset; a revoke and a stop wait for the
messages in hand and commit them before the partitions go.

**What it brings.**

- A slow or failing message delays its own partition, never the others of the consumer.
- A message is never committed before it is handled, so a crash or a rebalance never skips one.
- A partition that falls behind takes a bounded amount of memory.
- A rebalance or a shutdown does not hand a message in hand to another member half done.

**broker-u349** broker-t340, broker-t341, broker-t343, broker-t296

## The consumer's span continues the publisher's trace

**Situation.** A request creates an order, the order service publishes an event, and a listener in
another service fails while handling it. In the tracing backend the request and the listener
should be one trace, with the listener's work, its retries and the dead letter under it, and the
listener's log lines should carry the same trace id.

**In NestJS.** Nest has no tracing of its own. The OpenTelemetry instrumentations patch a client
library (one package per library), each with its own span names and attributes, and the log lines
of a handler carry the trace only when the logger is wired to OpenTelemetry by hand.

**What Leyyo offers.** With `@leyyo/app-otel` imported, `publish` writes `traceparent` from the
active span, and every try of a received message runs in a span `process <topic>` that continues
that trace; the dead-letter step runs in `settle <topic>`. The listener method's span is a child of
the `process` span, and the lines written after it (the handler's failure, the dead letter) carry
the trace ids. The spans end with the attributes of the message's context: `messaging.system`,
`messaging.destination.name`, `messaging.consumer.group.name`, `messaging.message.id` and the
driver's own (Kafka's partition and offset). It sits in the base, so every driver has it.

**What it brings.**

- One trace from the request to the listener, over any of the six brokers, with no code in
  handlers.
- The same span names and attributes on every driver, so one dashboard covers them.
- The failure line of a handler leads to its trace.
- Without a tracer nothing is started.

**broker-u350** broker-t342

## A lazy listener declared on its class

**Situation.** The heavy report listener of a service should load on its first message, but its
team keeps the topics and options of a listener where they read them every day: on `@Listener` and
`@OnEvent` of the class. Declaring them a second time with `listeners.lazy` in a unit file means two
places to keep in step.

**In NestJS.** A message handler cannot be declared without its class; `LazyModuleLoader` loads a
module only from code that calls it.

**What Leyyo offers.** `@Lazy()` on a `@Listener` class. `leyyo extract` reads the class and writes its
record (the options of `@Listener`, and each `@OnEvent` method with its topics) into
`src/leyyo/gen/lazy.ts`, which `main.ts` imports first. At start the listener is subscribed from
the record without importing its file; the class loads on its first message and is compared with
its record. A stale record (the class changed after `leyyo extract`) is the developer warning
`leyyo.core.lazy.stale.record`, and a message of a recorded topic the class no longer handles goes
to the dead letters instead of being acknowledged unhandled. With `LEYYO_LAZY=off`, or a class
imported early, the listener is mounted eagerly from its class. A class declared by both a record
and `listeners.lazy`, or a record without a topic, stops the start.

```ts
@Fqn('velo.reports.ReportListener')
@Lazy()
@Listener({ purpose: 'reports' })
export class ReportListener {
  @OnEvent('reports.report-asked')
  async asked(data: ReportAskedDto): Promise<void> { ... }
}
```

**What it brings.**

- One declaration, on the class, for an eager and a lazy listener alike.
- The start still imports nothing of the class; the consumer is subscribed from the start.
- A forgotten `leyyo extract` shows as a warning and dead letters that can be replayed, never as lost
  messages.
- Tests load every lazy class at start with one variable.

**broker-u351** broker-t344, broker-t345, broker-t346

## A job in an isolated worker publishes on the main thread's broker

**Situation.** A nightly job runs in an isolated worker of `@leyyo/core` so that its heavy imports
are freed after each run. At its end it must publish `rentals.report-built`. A broker of its own in
the worker would start on every run and add one more client to the server per worker alive.

**In NestJS.** A `worker_threads` worker has none of the application's providers: the team creates a
client in the worker, or posts its own messages to the main thread and carries the correlation id
and the trace by hand.

**What Leyyo offers.** In an isolated worker the `@Publish` methods, `publish` and `publishMany` go
to the main thread through `isolated.relay` of `@leyyo/core`, which publishes on its open broker of
the same name, in the context of the worker's call: the message carries the worker's correlation id
and propagated fields, and the headers, metrics and policies are the main thread's. An error of the
main thread (a reserved header) fails the worker's call as its own class. Nothing opens or
subscribes in the worker.

**What it brings.**

- A class moves into a worker without changing how it publishes.
- One broker per pod, whatever runs in its workers.
- About 30 to 35 µs a call (`bench/relay.bench.ts` of the base), against the tens of milliseconds a worker costs anyway.

**broker-u355** broker-t353

## Messages pushed by an edge queue or a push subscription

**Situation.** A service runs where no process can hold a consumer open: a queue consumer of an
edge runtime, a function triggered by a topic, a push subscription of a hosted broker that calls an
endpoint. The platform hands over a batch and wants to know, for each message, whether to
acknowledge it or to deliver it again, and after how long.

**In NestJS.** A microservice transport pulls from its broker; a pushed batch has no entry point, so
a team writes its own handler around the platform's API, without the input checks, the context, the
timeouts, the dead letters and the metrics of its `@EventPattern` handlers.

**What Leyyo offers.** `listeners.useMode('push')` mounts the listeners without a consumer of the
driver, so the broker opens nothing at start. The host passes the platform's messages, as
`WireMessage`s, to `listeners.deliver({ topic, messages })`, which runs each through the same
`@OnEvent` method as a pulled message and answers a `DeliveryOutcome` per message, in order:
`isAcked`, or given back with `retryDelayMs`. With `single-try`, the default, the platform keeps the
retries and its `deliveryCount` counts the tries, so a message reaches `<topic>.dlq` after the same
`retries + 1` tries as a pulled one. `WireMessage` and `DeliveryOutcome` are stable public
contracts.

```ts
listeners.useMode('push');
export default {
  async queue(batch) {
    const outcomes = await listeners.deliver({
      topic: 'orders.order-created',
      messages: batch.messages.map(toWire),
    });
    batch.messages.forEach((m, i) => {
      const outcome = outcomes[i];
      if (outcome?.isAcked) m.ack();
      else m.retry({ delaySeconds: Math.ceil((outcome?.retryDelayMs ?? 0) / 1000) });
    });
  },
};
```

**What it brings.**

- The same listeners run pulled and pushed messages; moving a service to an edge runtime changes its
  entry point, not its listeners.
- No consumer, no group and no open connection at start; the broker opens on the first publish or
  dead letter.
- A shutdown, a pause or a stop gives every message back, so the platform delivers it again.
- Lazy listeners load on their first pushed message as on a pulled one.

**broker-u360** broker-t357, broker-t358, broker-t359

## A message nobody waits for anymore is not run

**Situation.** A checkout publishes `orders.offer-made`: the customer has fifteen minutes to
accept. The consumer was down for an hour, and on its return it finds a thousand offers whose time
is over. Running them sends mails about offers that no longer exist and holds back the fresh ones
behind them.

**In NestJS.** Two transports pass on an expiry of their broker, given per message: `expiration` of
`RmqRecordBuilder` (RabbitMQ, milliseconds) and `messageExpiryInterval` of `MqttRecordBuilder` (MQTT
5, seconds). The broker then drops the late message itself. Kafka, NATS and Redis have none: a team
puts an `expiresAt` into the payload and checks it at the top of every handler. On no transport does
a handler learn how much time is left.

**What Leyyo offers.** A publish may give its message a `deadline` (a `Date` or epoch
milliseconds), written to the `Deadline` header as ISO 8601 in UTC. On every driver a message past
it is not run, also between two tries: it is acknowledged, logged once as a warning and counted
with the result `expired` of `broker_messages_consumed_total`; it is not tried again and is no
dead letter. A message within it runs with the deadline in its context (`callDeadline.remainingMs`,
`callDeadline.signal`), and the calls its handler makes send the time left.

```ts
await main.publish('orders.offer-made', {
  key: offer.id,
  data: offer,
  deadline: new Date(Date.now() + 15 * 60_000),
});
```

**What it brings.**

- One option, the same on six brokers. It is ahead where the broker has no expiry of its own
  (Kafka, NATS); on RabbitMQ dropping a late message is at parity.
- Late messages are counted (`result="expired"`) and logged, never run and never mixed into the
  dead letters, which stay the list of real failures.
- A handler that calls other services passes the time left on, so nobody works past the deadline.

**Why it is shaped this way.** The header holds a time, not a time left: a message waits in the
broker for a time nobody knows when it is written. It is given per message and never taken from the
deadline of the call that publishes, since an event published by a request is meant to outlive it.
A late message is dropped rather than dead-lettered (2026-12-23): nobody waits for its work, so a
dead letter of it would only be deleted, and the metric shows how many came late. The same rule
holds for MQTT and Pub/Sub messages; a replay drops a dead letter that is late by then.

**broker-u482** broker-t474, broker-t475, broker-t476, broker-t480

**broker-e483** broker-t477, broker-t478, broker-t479, broker-t481, broker-t485, broker-t486

**broker-d484** broker-t476 — a `Deadline` header set by hand is refused; a replay drops a late dead letter as expired (broker-t479)

## A message published twice runs once per group

**Situation.** Every broker delivers at least once, and so does a publisher that must not lose a
message: the relay of an outbox publishes a row, its delete fails, and another pod publishes it
again after the lease. The handler of an order would charge, mail or count it twice. Teams answer
with a table of handled ids per service, each written a little differently, and usually without
the hard parts: two pods that take the copies at the same moment, and a handler that failed after
its id was written, whose retry is then dropped.

**In NestJS.** `@nestjs/microservices` itself has no inbox: a handler gets every copy. Two
packages add one. `OutboxInbox` of `@nestjs/outbox` dedupes by message id per consumer: its
`@OnOutboxMessage` handlers use it on their own, and an `@EventPattern` handler calls
`process` or `processInTransaction` itself. `@Idempotent` of `@nestjs/idempotency` runs a
microservice handler once per key (a property of the payload or a transport header) and answers a
retry with the stored result, for 24 hours by default (`ttl`); its lock holds across pods in a
shared store and ends by itself when the pod dies.

**What Leyyo offers.** The base drops the copy before the handler, on every driver. A message
with an `event-id` header (the outbox's relay writes it) is claimed
for its topic and its group before its first try, marked finished once it is settled, and released
when it comes again, so a failed handler never leaves its event taken. A copy of a finished event is
acknowledged without a run and counted in `broker_messages_duplicate_total`; a copy of an event
that still runs elsewhere waits for it, so the message survives a pod that dies on it.

```ts
CacheIoredis.create('events').configure(CACHE_IOREDIS_CONFIG).attach();
BrokerKafka.create()
  .configure({ ...options, eventLedger: 'events', eventWindowMs: 86_400_000 })
  .attach();
```

**What it brings.**

- No code and no decorator in a handler: a second copy within the window never reaches it
  (broker-t493). `@Idempotent` is written on each handler, and `OutboxInbox` is called in each
  `@EventPattern` handler.
- Two copies taken at the same moment run it once, also in two pods (broker-t495). `@Idempotent`
  runs it once too, but fails the copy that comes meanwhile (`IDEMPOTENCY_KEY_IN_USE`) instead of
  holding it; `OutboxInbox.process` holds it, within one process only.
- A pod that dies in the handler loses nothing: the copy another pod holds runs once the claim of
  the dead one ran out (broker-t594).
- A handler that fails keeps its retries: its event is free for the next delivery (broker-t494).
- Each group runs an event once, so the mailer and the invoice generator of one service both get
  it; a message without an `event-id` is never taken for a copy (broker-t496).
- The window has an end (`eventWindowMs`, 24 hours by default), so the ledger never grows without
  bound (broker-t497).
- NestJS is ahead in one case: `processInTransaction` of `OutboxInbox` records the message in the
  transaction of the handler's own writes, so those writes happen exactly once. The ledger here is
  written outside that transaction.

**Why it is shaped this way.** It is the broker's own ledger, not `@Idempotent` of
`@leyyo/caller-idempotency` (decided 2026-12-23): the key is in the envelope, not in the data, a
consumer should not need the caller packages, and an inbox only drops, where `@Idempotent` keeps
an answer to replay. It narrows the copies and does not promise exactly-once: past the window, or
when a pod dies between the handler and the finish, a copy runs, so a handler stays idempotent.

**broker-u501** broker-t450, broker-t493, broker-t494, broker-t495, broker-t496, broker-t497, broker-t594, broker-t595, broker-t596

## The inbox in a store of the service's own

**Situation.** The default ledger lives in the memory of a pod, and the shared one in a cache. A
service without a cache, or one that wants the window to survive a restart of its Redis, has a
database already and wants the handled events there.

**In NestJS.** The inbox of `@nestjs/outbox` takes a store of the service's own: a class with the
three methods of `OutboxInboxStore` (`recordInbox`, `hasInbox`, `pruneInbox`), registered with
`OutboxStorage.registerSource({ inbox })`. `@Idempotent` takes an `IdempotencyStore` the same
way.

**What Leyyo offers.** `brokerEventLedgers.attach(broker, ledger)` gives a broker any
`BrokerEventLedger`: three calls (`claim`, `finish`, `release`) over a table of the service. It
wins over a named cache, and `attachMemory(broker)` keeps one broker in memory while the others
share a cache.

```ts
brokerEventLedgers.attach('main', {
  claim: (topic, group, eventId, holdMs) => inbox.claim(topic, group, eventId, holdMs),
  finish: (topic, group, eventId, windowMs) => inbox.finish(topic, group, eventId, windowMs),
  release: (topic, group, eventId, claim) => inbox.release(topic, group, eventId, claim),
});
```

**What it brings.**

- The same drop, count and release as with a cache, on the store the service already runs
  (broker-t498). Plugging in a store is at parity with NestJS; the handlers stay as they are.
- A store that is down never runs a message unasked: the delivery is given back and comes again;
  a finish that fails leaves the message settled, with a warning (broker-t499).

**Why it is shaped this way.** Losing the ledger loses no message, only lets a copy run, so a
cache is allowed and a database is a choice, not a need. The ledgers are kept by the name of
their broker: a broker has one inbox. The ready backend on a database is the next case.

**broker-u502** broker-t498, broker-t499

## The inbox in the database the service already has

**Situation.** A service with several pods wants its copies dropped across pods and over restarts,
and it has a database but no Redis, or does not want its inbox to vanish with a cache. Writing the
table of handled ids by hand means the hard parts again: two pods that insert at the same moment,
a hold that ended, a late release, and removing old rows.

**In NestJS.** `@nestjs/outbox` ships the inbox table for PostgreSQL (`PostgresOutboxStore`) and
for MySQL and MariaDB (`MySqlOutboxStore`), with its unique key and its migrations; on another
database the table is the team's. Nothing deletes old records: the service calls
`OutboxInbox.prune` itself, from a job of its own.

**What Leyyo offers.** `@leyyo/broker-records` keeps the inbox in one collection of a record store
of `@leyyo/record`, on every database the record stores run on:

```ts
import { BrokerInboxRecords } from '@leyyo/broker-records';

PostgresRecordStore.create().database(database).attach();
BrokerInboxRecords.create().configure({ store: 'main' }).attach();
```

**What it brings.**

- One record per event of a group in `leyyo_broker_inbox`, claimed by one insert the database
  decides, released at the revision read; times by the database's clock, so pods with different
  clocks agree (broker-t511, broker-t512). On PostgreSQL and MySQL a ready table is at parity; the
  other databases of the record stores are what it adds.
- Two pods on one store run an event once per group, and a failed try gives its claim back
  (broker-t517).
- Old rows go by themselves: a claim removes the ended ones in the background, at most every 10
  minutes, without a timer or a job to deploy; a failed removal never fails a message
  (broker-t513, broker-t514).
- The table comes with `leyyo run core.schema`; until it is there, messages are given back, never
  run unasked (broker-t515). One setup per broker (broker-t516).

**Why it is shaped this way.** The records contract already had what an inbox needs (an insert
that fails on a taken key with a TTL field, a removal by revision), so the ledger fakes nothing
with a read before a write. The purge rides on the claims because the ledger has no lifecycle of
its own, and a consumer without messages has nothing to remove.

**broker-u518** broker-t511, broker-t512, broker-t513, broker-t514, broker-t515, broker-t516, broker-t517

## One suite for every inbox

**Situation.** An inbox that is almost right is worse than none: a claim that two pods both get,
or a late release that frees another delivery's claim, shows only under load, in production. A
team that writes a ledger of its own (a table, another cache) has no way to know it is right.

**In NestJS.** `@nestjs/outbox/testing` exports `outboxInboxStoreContract()`: the contract of an
inbox store as cases for any test runner, with concurrency cases on request (`concurrent`).
`@nestjs/idempotency/testing` has `idempotencyStoreContract()` for its stores.

**What Leyyo offers.** `ledgerSuite` of `@leyyo/broker-testing` is the contract as tests; every
ledger of Leyyo runs it (memory, cache, records on memory, PostgreSQL and MySQL), and a ledger of
the service's own runs it with one call:

```ts
import { ledgerSuite } from '@leyyo/broker-testing';

ledgerSuite('our inbox', async () => ({ ledger: new OurInbox(database) }));
```

**What it brings.**

A ready contract for a store of the service's own is at parity with NestJS. What this one checks:

- Twenty claims of one event at once: exactly one token, also when a hold just ran out
  (broker-t505); a hold that blocks until its time passed (broker-t504, broker-t506).
- A late release leaves the claim another delivery took; a finished event is never freed by the
  claim that ran it (broker-t507, broker-t509).
- The window of a finished event, and events kept apart by topic and group (broker-t508,
  broker-t510).

**Why it is shaped this way.** Each test takes event ids of its own, so the suite runs on a shared
database without emptying it; a target may hand a clock to move, so a ledger on a fake clock runs
it in milliseconds and one on a real server waits.

**broker-u519** broker-t504, broker-t505, broker-t506, broker-t507, broker-t508, broker-t509, broker-t510

## The schema of every event in a registry, its id in each message

**Situation.** An event is a contract between teams that deploy on their own. A producer changes
a field of its DTO, its tests pass, and the consumers of three other services fail on the next
message, in production. A schema registry holds the schema of each event, refuses a change that
breaks the agreed compatibility, and lets a consumer know exactly which schema a message was
written with.

**In NestJS.** The Kafka transport has no registry support. Teams add
`@kafkajs/confluent-schema-registry`, write the schema of each event a second time (Avro or JSON
Schema next to the DTO class), encode and decode by hand in every producer and handler, and wire
a compatibility check into the pipeline themselves; it is tied to Kafka.

**What Leyyo offers.** `@leyyo/broker-schema-registry`, one setup line next to the broker's:

```ts
BrokerSchemaRegistry.create().configure(BROKER_SCHEMA_REGISTRY_CONFIG).attach();
```

The producers and listeners stay as they are. At start the JSON Schema of the DTO of every
`@Publish` method is registered under `<topic>-value`; every message carries the id of its schema
in the `Schema-Id` header; with `shouldValidate` a consumer checks each payload against the
schema of that id; `leyyo run broker.schema-check` asks the registry before a deploy.

**What it brings.**

- No second schema: it comes from the DTO, the same one the AsyncAPI document shows
  (broker-t523, broker-t530).
- A build that breaks its consumers does not start, and the pipeline says so before the deploy,
  with what the registry found (broker-t524, broker-t528, broker-t531).
- A message of a declared event never goes without its id: with the registry down a first
  publish fails and sends nothing, while events whose id is kept go on (broker-t525).
- A payload that does not fit, an unknown id and a schema of another kind go to the dead letters
  with their own error, without a further try; the consumer keeps running (broker-t526).
- The same on Kafka, RabbitMQ, NATS, SNS/SQS, Pub/Sub and Service Bus: the id is a header, the
  payload stays plain JSON (broker-t520, broker-t521, broker-t522).
- Basic credentials or a bearer token from the config, never in a log or an error; services
  without a write grant only look their ids up (broker-t527, broker-t528, broker-t529).
- A payload that does not fit its DTO never leaves the service, also from a plain
  `broker.publish`; a message that names the schema of another event is refused on the consumer
  (broker-t549, broker-t550, broker-t555).
- Renaming a DTO class, nested ones too, changes nothing in the registry; a change inside a
  nested class is seen (broker-t553, broker-t555).
- A registry outage shows as `DEGRADED` with whether publishing goes on, and in
  `broker_schema_registry_*` metrics; no pod leaves the traffic for it (broker-t551, broker-t552).
- On Kafka, one option writes the id in the Confluent wire format, so teams on Confluent's JSON
  Schema serializers and deserializers share the topics (broker-t554, broker-t556).
- A `@Publish` method pays for one check of its payload, not two: the registry trusts the
  `@Input` of the same DTO, and nothing a caller passes can claim that check (broker-t564,
  broker-t565, broker-t566, broker-t567).
- When the registry is down, the publish that needs it says so itself, with the topic and the
  subject; the events that do not need it keep going (broker-t563).

**Why it is shaped this way.** The id is in a header by default, not in the Confluent wire
format in front of the payload: that format changes the bytes for every consumer that reads plain
JSON, and Confluent's deserializers are the only readers it adds, so it is an option of the Kafka
driver for the topics shared with them. The registry
speaks the Confluent REST API because Confluent, Apicurio, Redpanda and Karapace all serve it.
JSON Schema is the default, because the DTOs already have one; Avro and Protobuf are made from it.

**broker-u532** broker-t520, broker-t521, broker-t522, broker-t523, broker-t524, broker-t525, broker-t526, broker-t527, broker-t528, broker-t529, broker-t530, broker-t531, broker-t549, broker-t550, broker-t551, broker-t552, broker-t553, broker-t554, broker-t555, broker-t556, broker-t563, broker-t564, broker-t565, broker-t566, broker-t567

## An event shared with a team that reads Avro or Protobuf

**The need.** The orders service publishes JSON. The data platform reads its topics with
Confluent's Avro deserializer, and a Go service has Protobuf classes. Both ask for a schema in the
registry and for the wire format their libraries know.

**Without it.** A `.avsc` or a `.proto` file is kept by hand next to the DTO, and an encoder is
called before each publish. The two drift apart; a field the file lacks is dropped by the encoder
without an error, and a `null` where the format has none is found by the first message that holds
it, in production.

**With leyyo.** `format: 'avro'` (or `formatOf` for some topics) on the setup of the registry. The
schema is made from the DTO, a field that cannot be said in it ends the start with its name, a
value that would be lost fails the publish, and listeners get the same data as before. On AWS,
`GlueSchemaRegistry` does the same with Glue.

**Why it is shaped this way.** JSON stays the default: it is readable, and every driver carries it.
SNS and SQS carry text only, so a binary event is refused there instead of being wrapped in a
base64 text no other reader expects. Field numbers of Protobuf come from the names of the fields,
so a DTO may be reordered freely.

**broker-u586** broker-t572, broker-t573, broker-t574, broker-t575, broker-t576, broker-t577, broker-t578, broker-t579, broker-t580, broker-t581, broker-t582, broker-t583, broker-t584, broker-t585

## At parity with NestJS

- Kafka (and Redpanda) and RabbitMQ publish and subscribe, consumer groups and named connections
  (`brokers.get(name)`, like `ClientsModule`).
- Prometheus metrics (`broker_messages_published_total`, `broker_messages_consumed_total`,
  `broker_message_duration_seconds`): Nest has them through `@willsoto/nestjs-prometheus` and code
  per handler; Leyyo measures them with no code once `@leyyo/app-infra` is imported.
- Health checks per broker (`broker-<name>` on `/infra/ready`): Nest has `@nestjs/terminus`
  indicators for some transports; Leyyo asks each server one cheap question.
- A memory broker (`BrokerMemory`) for tests.
- Retries of a failed handler in the process with a growing wait (`@Retry` of
  `@nestjs/resilience`), and a time limit per attempt with an `AbortSignal` (`@Timeout`,
  `@Signal()`). Leyyo has them on for every handler; the dead letters after them and the grace
  period are what it adds.
- Dropping a second copy of a message (`@Idempotent` of `@nestjs/idempotency`, `OutboxInbox` of
  `@nestjs/outbox`), a store of the service's own for it, and a contract suite to test that store.
- An expiry per message on RabbitMQ (`expiration` of `RmqRecordBuilder`).

**broker-u29** broker-t168, broker-t135, broker-t218, broker-t260

**broker-d283** broker-t114
