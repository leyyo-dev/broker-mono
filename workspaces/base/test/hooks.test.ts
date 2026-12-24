import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  BaseError,
  Config,
  ConflictError,
  Field,
  hookReplyTool,
  InternalServerError,
  logger,
  Secret,
  sourceHookTool,
  sourceHooks,
  messagingHookTool,
  systemInfo,
  type HookTransport,
  type MessagingPolicy,
  type SourceClosed,
  type SourceOpened,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerSetup,
  brokerHookReplier,
  brokerHookTransport,
  brokers,
  HOOK_REPLY_TO_HEADER,
  HOOK_REQUEST_ID_HEADER,
  HookReplyInvalidError,
  HookRequestTimeoutError,
  type BrokerHook,
  type BrokerMessage,
  type BrokerOptions,
  type BrokerSettings,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { openMemory } from './fixtures/support.ts';

/** The options of a memory broker with a secret, as a driver with credentials has. */
interface SecretMemoryOptions extends BrokerOptions {
  readonly user?: string | undefined;
  readonly password?: string | undefined;
}

@Config('broker.test.SecretMemoryConfig', { prefix: 'BROKER_SECRET_MEMORY', onDemand: true })
class SecretMemoryConfig implements SecretMemoryOptions {
  @Field('leyyo.core.PlainText | undefined')
  user: string | undefined;
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  password: string | undefined;
}

/** A memory broker whose config class marks `password` as a secret, like NATS or RabbitMQ. */
class SecretMemory extends BrokerMemory {
  static createSecret(name?: string): BrokerSetup<SecretMemory, SecretMemoryOptions> {
    return new BrokerSetup<SecretMemory, SecretMemoryOptions>(
      name,
      (settings, n) => new SecretMemory(n, settings),
      SecretMemoryConfig,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<SecretMemoryOptions, SecretMemoryOptions>,
  ) {
    super(name, settings);
  }
}

const KEY = { id: 'k1', secret: 'broker-hook-test-key' };

afterEach(() => {
  brokers.$testReset();
  sourceHooks.$testReset();
  logger.$testReset();
});

describe('broker hooks', () => {
  test('[broker-t141] an attached hook hears a broker open and close, the secret digested', async () => {
    const opened: SourceOpened[] = [];
    const closed: SourceClosed[] = [];
    const hook: BrokerHook = {
      opened: (e) => {
        opened.push(e);
      },
      closed: (e) => {
        closed.push(e);
      },
    };
    brokers.hook(hook, { digestKey: KEY });
    const broker = SecretMemory.createSecret('events')
      .configure({ user: 'leyyo', password: 'Foobar123!!', retries: 2 })
      .attach();
    await broker.connect();
    await testTool.settle();
    assert.equal(opened.length, 1);
    const event = opened[0];
    assert.equal(event?.area, 'broker');
    assert.equal(event.tech, 'memory');
    assert.equal(event.name, 'events');
    assert.equal(event.driver, 'SecretMemory');
    assert.equal(event.given, 'options');
    assert.equal(event.hasNative, false);
    testMatch.same(event.fields, {
      user: 'leyyo',
      password: sourceHookTool.digest('Foobar123!!', KEY),
      retries: 2,
    });
    assert.ok(!JSON.stringify(event).includes('Foobar123'));
    testMatch.same(event.omitted, []);
    await broker.close();
    await testTool.settle();
    assert.equal(closed.length, 1);
    assert.equal(closed[0]?.name, 'events');
    assert.ok(closed[0].openMs >= 0);
  });

  test('[broker-t142] without a digest key a secret is left out', async () => {
    const opened: SourceOpened[] = [];
    brokers.hook({
      opened: (e) => {
        opened.push(e);
      },
    });
    const broker = SecretMemory.createSecret().configure({ password: 'Foobar123!!' }).attach();
    await broker.connect();
    await testTool.settle();
    testMatch.same(opened[0]?.fields, {});
    testMatch.same(opened[0]?.omitted, ['password']);
  });

  test('[broker-t143] opens once, and a broker never opened tells no close', async () => {
    const events: string[] = [];
    brokers.hook({
      opened: () => {
        events.push('opened');
      },
      closed: () => {
        events.push('closed');
      },
    });
    const broker = await openMemory();
    await broker.connect();
    await broker.close();
    await broker.close();
    await BrokerMemory.create('never').configure({}).attach().close();
    await testTool.settle();
    testMatch.same(events, ['opened', 'closed']);
  });

  test('[broker-t144] a transport attached as a hook takes broker.opened on leyyo.broker.opened', async () => {
    const bus = await openMemory('bus');
    brokers.hook(brokerHookTransport(bus));
    const got: BrokerMessage[] = [];
    await bus.$leyyo.subscribe({
      topics: 'leyyo.broker.opened',
      purpose: 'registry',
      handler: (m) => {
        got.push(m);
        return Promise.resolve();
      },
    });
    const other = await openMemory('other');
    await testTool.settle();
    await bus.drain();
    assert.equal(got.length, 1);
    assert.equal(got[0]?.key, 'broker:other');
    assert.equal((got[0].data as SourceOpened).name, 'other');
    await other.close();
  });
});

describe('brokerHookTransport', () => {
  test('[broker-t145] send publishes to leyyo.{channel}, keyed by area and name', async () => {
    const broker = await openMemory();
    const transport = brokerHookTransport(broker);
    await transport.send('sql.opened', { area: 'sql', name: 'main', tech: 'postgres' });
    await transport.send('scheduler.beat', { pod: 'p1' });
    const messages = broker.native.get('leyyo.sql.opened') ?? [];
    assert.equal(messages.length, 1);
    assert.equal(messages[0]?.key, 'sql:main');
    testMatch.same(JSON.parse(String(messages[0].value)), {
      area: 'sql',
      name: 'main',
      tech: 'postgres',
    });
    assert.equal(broker.native.get('leyyo.scheduler.beat')?.[0]?.key, undefined);
  });

  test('[broker-t354] an event before the broker opens waits for it; one after it closed is dropped, no hook fails', async () => {
    const lines = logger.$testCapture();
    const bus = BrokerMemory.create('bus').configure({}).attach();
    sourceHooks.hook(brokerHookTransport(bus));
    // Another source opens first, as a data source may at start: its event waits for the bus.
    const other = await openMemory('other');
    await testTool.settle();
    await bus.connect();
    await testTool.settle();
    const opened = (bus.native.get('leyyo.broker.opened') ?? []).map((m) => m.key);
    testMatch.same(opened, ['broker:other', 'broker:bus']);
    // The bus closes first, as it may at shutdown: the closes after it have nowhere to go.
    await bus.close();
    await other.close();
    await testTool.settle();
    testMatch.same(
      lines.filter((l) => l.level === 'warn' || l.level === 'error').map((l) => l.message),
      [],
    );
  });

  test('[broker-t146] consume reads leyyo.{channel} in a group of the service until stopped', async () => {
    const broker = await openMemory();
    const got: unknown[] = [];
    const transport = brokerHookTransport(broker, { group: 'billing-service' });
    const stop = await transport.consume('scheduler.pause-job', (data) => {
      got.push(data);
      return Promise.resolve();
    });
    const sender = brokerHookTransport(broker);
    await sender.send('scheduler.pause-job', { job: 'a' });
    await broker.drain();
    testMatch.same(got, [{ job: 'a' }]);
    await stop();
    await sender.send('scheduler.pause-job', { job: 'b' });
    await broker.drain();
    testMatch.same(got, [{ job: 'a' }]);
  });

  test('[broker-t147] request waits for the answer with its id on leyyo.{channel}.reply', async () => {
    const broker = await openMemory();
    // The other side: answers each request on its reply topic, with its id.
    await broker.$leyyo.subscribe(
      {
        topics: 'leyyo.scheduler.jobs',
        purpose: 'server',
        handler: async (m) => {
          const id = m.headers[HOOK_REQUEST_ID_HEADER] ?? '';
          const replyTo = m.headers[HOOK_REPLY_TO_HEADER] ?? '';
          // An answer to another request comes first and is dropped.
          await broker.$leyyo.publish(replyTo, {
            data: hookReplyTool.ok({ jobs: [] }),
            headers: { [HOOK_REQUEST_ID_HEADER]: 'other' },
          });
          await broker.$leyyo.publish(replyTo, {
            data: hookReplyTool.ok({ jobs: [(m.data as { prefix: string }).prefix + 'job'] }),
            headers: { [HOOK_REQUEST_ID_HEADER]: id },
          });
        },
      },
      'scheduler-server',
    );
    const transport = brokerHookTransport(broker);
    const [one, two] = await Promise.all([
      transport.request<{ jobs: string[] }>('scheduler.jobs', { prefix: 'a-' }),
      transport.request<{ jobs: string[] }>('scheduler.jobs', { prefix: 'b-' }),
    ]);
    testMatch.same(one, { jobs: ['a-job'] });
    testMatch.same(two, { jobs: ['b-job'] });
    const request = broker.native.get('leyyo.scheduler.jobs')?.[0];
    assert.equal(request?.headers[HOOK_REPLY_TO_HEADER], 'leyyo.scheduler.jobs.reply');
    assert.ok([...broker.native.keys()].includes('leyyo.scheduler.jobs.reply'));
  });

  test('[broker-t148] request fails with HookRequestTimeoutError when nobody answers', async () => {
    const broker = await openMemory();
    const transport = brokerHookTransport(broker, { timeoutMs: 20 });
    const error = await transport.request('scheduler.state', { job: 'a' }).catch((e: unknown) => e);
    assert.ok(error instanceof HookRequestTimeoutError);
    testMatch.like(error.params, {
      channel: 'scheduler.state',
      timeoutMs: 20,
    });
  });

  test('[broker-t149] checks the timeout', async () => {
    const broker = await openMemory();
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        Promise.resolve(brokerHookTransport(broker, { timeoutMs: 0 })),
      ),
      'leyyo.broker.invalid-options',
    );
  });

  test('[broker-t150] a request on a closed broker fails at once and leaves no timer', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    const transport: HookTransport = brokerHookTransport(broker, { timeoutMs: 20 });
    await assert.rejects(transport.request('scheduler.state'));
  });

  test('[broker-t151] shared: two instances of a service share one group, one takes each message', async () => {
    const broker = await openMemory();
    const got: string[] = [];
    for (const instance of ['pod-a', 'pod-b']) {
      const transport = brokerHookTransport(broker, { group: 'billing-service', instance });
      await transport.consume(
        'scheduler.trigger-job',
        (data) => {
          got.push(`${instance}:${(data as { job: string }).job}`);
          return Promise.resolve();
        },
        { mode: 'shared' },
      );
    }
    const sender = brokerHookTransport(broker);
    await sender.send('scheduler.trigger-job', { job: 'a' });
    await sender.send('scheduler.trigger-job', { job: 'b' });
    await broker.drain();
    testMatch.same(
      got.map((g) => g.split(':')[1]),
      ['a', 'b'],
    );
  });

  test('[broker-t152] broadcast: every instance of a service takes every message', async () => {
    const broker = await openMemory();
    const got: string[] = [];
    const stops: (() => Promise<void>)[] = [];
    for (const instance of ['pod-a', 'pod-b']) {
      const transport = brokerHookTransport(broker, { group: 'billing-service', instance });
      stops.push(
        await transport.consume(
          'scheduler.pause-job',
          (data) => {
            got.push(`${instance}:${(data as { job: string }).job}`);
            return Promise.resolve();
          },
          { mode: 'broadcast' },
        ),
      );
    }
    const sender = brokerHookTransport(broker);
    await sender.send('scheduler.pause-job', { job: 'a' });
    await broker.drain();
    testMatch.same(got.sort(), ['pod-a:a', 'pod-b:a']);
    await stops[0]?.();
    await sender.send('scheduler.pause-job', { job: 'b' });
    await broker.drain();
    testMatch.same(got.sort(), ['pod-a:a', 'pod-b:a', 'pod-b:b']);
  });

  test('[broker-t153] brokerHookReplier answers a request with an ok HookReply', async () => {
    const broker = await openMemory();
    await brokerHookReplier(broker, { group: 'scheduler-server' }).answer('scheduler.jobs', (q) =>
      Promise.resolve({ jobs: [(q as { prefix: string }).prefix + 'job'] }),
    );
    const transport = brokerHookTransport(broker, { instance: 'pod-a' });
    testMatch.same(await transport.request('scheduler.jobs', { prefix: 'a-' }), {
      jobs: ['a-job'],
    });
    // The answer of the request, among the probes the transport sent first (`_probe`).
    const id = broker.native.get('leyyo.scheduler.jobs')?.[0]?.headers[HOOK_REQUEST_ID_HEADER];
    const reply = broker.native
      .get('leyyo.scheduler.jobs.reply')
      ?.find((m) => m.headers[HOOK_REQUEST_ID_HEADER] === id);
    testMatch.same(JSON.parse(String(reply?.value ?? '')), {
      isOk: true,
      data: { jobs: ['a-job'] },
    });
  });

  test('[broker-t154] a refusal of a registered class rejects with that class', async () => {
    const broker = await openMemory();
    await brokerHookReplier(broker, { group: 'scheduler-server' }).answer(
      'scheduler.pause-job',
      () => Promise.reject(new ConflictError({ job: 'a' })),
    );
    const transport = brokerHookTransport(broker);
    const error = await transport
      .request('scheduler.pause-job', { job: 'a' })
      .catch((e: unknown) => e);
    assert.ok(error instanceof ConflictError);
    testMatch.like(error.params, { job: 'a' });
  });

  test('[broker-t155] a refusal of an unknown name rejects with a BaseError carrying the name', async () => {
    const broker = await openMemory();
    // The other side is not Leyyo's and refuses with a class this process does not know.
    await broker.$leyyo.subscribe(
      {
        topics: 'leyyo.scheduler.pause-job',
        purpose: 'server',
        handler: (m) =>
          broker.$leyyo.publish('leyyo.scheduler.pause-job.reply', {
            data: {
              isOk: false,
              error: { name: 'JobFrozenError', message: 'Job a is frozen', params: { job: 'a' } },
            },
            headers: { [HOOK_REQUEST_ID_HEADER]: m.headers[HOOK_REQUEST_ID_HEADER] ?? '' },
          }),
      },
      'scheduler-server',
    );
    const transport = brokerHookTransport(broker);
    const error = await transport
      .request('scheduler.pause-job', { job: 'a' })
      .catch((e: unknown) => e);
    assert.ok(error instanceof BaseError);
    assert.equal(error.name, 'JobFrozenError');
  });

  test('[broker-t156] an answer that is not a HookReply rejects with HookReplyInvalidError', async () => {
    const broker = await openMemory();
    await broker.$leyyo.subscribe(
      {
        topics: 'leyyo.scheduler.jobs',
        purpose: 'server',
        handler: (m) =>
          broker.$leyyo.publish('leyyo.scheduler.jobs.reply', {
            data: { jobs: [] },
            headers: { [HOOK_REQUEST_ID_HEADER]: m.headers[HOOK_REQUEST_ID_HEADER] ?? '' },
          }),
      },
      'scheduler-server',
    );
    const transport = brokerHookTransport(broker);
    const error = await transport.request('scheduler.jobs').catch((e: unknown) => e);
    assert.ok(error instanceof HookReplyInvalidError);
    testMatch.like(error.params, { channel: 'scheduler.jobs' });
  });

  test('[broker-t157] a foreign error of the replier goes as an InternalServerError', async () => {
    const broker = await openMemory();
    await brokerHookReplier(broker, { group: 'scheduler-server' }).answer('scheduler.jobs', () =>
      Promise.reject(new TypeError('secret detail')),
    );
    const transport = brokerHookTransport(broker);
    const error = await transport.request('scheduler.jobs').catch((e: unknown) => e);
    assert.ok(error instanceof InternalServerError);
    const reply = String(broker.native.get('leyyo.scheduler.jobs.reply')?.[0]?.value ?? '');
    assert.ok(!reply.includes('secret detail'));
  });

  test('[broker-t158] the replier drops a message without a request id', async () => {
    const broker = await openMemory();
    let calls = 0;
    await brokerHookReplier(broker, { group: 'scheduler-server' }).answer('scheduler.jobs', () => {
      calls += 1;
      return Promise.resolve({});
    });
    await brokerHookTransport(broker).send('scheduler.jobs', { job: 'a' });
    await broker.drain();
    assert.equal(calls, 0);
    assert.equal(broker.native.get('leyyo.scheduler.jobs.reply'), undefined);
  });

  test('[broker-t159] an instance that is not kebab-case is refused', async () => {
    const broker = await openMemory();
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        brokerHookTransport(broker, { instance: 'Pod_A' }).consume(
          'sql.opened',
          () => Promise.resolve(),
          { mode: 'broadcast' },
        ),
      ),
      'leyyo.broker.invalid-instance',
    );
  });
  test('[broker-t160] a timeout while the publish still waits rejects the request, never the process', async () => {
    const broker = await openMemory();
    const leyyo = broker.$leyyo;
    const publish = leyyo.publish.bind(leyyo);
    // A publish slower than the hook's timeout (a leader election, a broker holding confirms).
    leyyo.publish = async (...args: Parameters<typeof publish>) => {
      await testTool.settle(60);
      return publish(...args);
    };
    const transport = brokerHookTransport(broker, { timeoutMs: 10 });
    const error = await transport.request('scheduler.state').catch((e: unknown) => e);
    assert.ok(error instanceof HookRequestTimeoutError);
  });
});

describe('leyyo. topics', () => {
  test('[broker-t161] an application cannot publish to, subscribe to or create a leyyo. topic', async () => {
    const broker = await openMemory();
    assert.equal(
      await testTool.rejectionCodeOf(() => broker.publish('leyyo.sql.opened', { data: {} })),
      'leyyo.broker.invalid-topic',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        broker.subscribe({
          topics: 'leyyo.sql.opened',
          purpose: 'spy',
          handler: () => Promise.resolve(),
        }),
      ),
      'leyyo.broker.invalid-topic',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => broker.ensureTopics(['leyyo.sql.opened'])),
      'leyyo.broker.invalid-topic',
    );
  });

  test('[broker-t162] a group service that is not kebab-case is refused', async () => {
    const broker = await openMemory();
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        brokerHookTransport(broker, { group: 'Billing' }).consume('sql.opened', () =>
          Promise.resolve(),
        ),
      ),
      'leyyo.broker.invalid-group',
    );
  });
});

describe('endpoints', () => {
  test('[broker-t163] a consumer is declared at subscribe and observed at its first message; a producer at its first publish', async () => {
    const declared: object[] = [];
    const observed: object[] = [];
    const hook: BrokerHook = {
      endpointDeclared: (e) => void declared.push(e),
      endpointObserved: (e) => void observed.push(e),
    };
    brokers.hook(hook);
    const broker = await openMemory('endpoints');
    const subscription = await broker.subscribe({
      topics: 'orders.order-created',
      purpose: 'invoice-generator',
      reason: 'bills every order',
      handler: () => Promise.resolve(),
    });
    await broker.publish('orders.order-created', { data: { id: 1 } });
    await broker.publish('orders.order-created', { data: { id: 2 } });
    await broker.drain();
    await testTool.settle();
    testMatch.like(declared, [
      {
        area: 'broker',
        tech: 'memory',
        source: 'endpoints',
        role: 'reader',
        target: 'orders.order-created',
        group: testMatch.text(/\.invoice-generator$/),
        mode: 'shared',
        reason: 'bills every order',
        kind: 'declared',
      },
    ]);
    testMatch.same(observed.map((e) => (e as { role: string }).role).sort(), ['reader', 'writer']);
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t164] a topic given by its policy: readers outside it are refused, the endpoints carry it', async () => {
    const declared: object[] = [];
    brokers.hook({ endpointDeclared: (e) => void declared.push(e) });
    const self = systemInfo.serviceName ?? 'unknown';
    const closed: MessagingPolicy = {
      target: 'orders.order-created',
      owner: 'order-service',
      access: { readers: ['billing-service'], writers: [] },
    };
    const mine: MessagingPolicy = { target: 'orders.order-paid', owner: self, category: 'order' };
    const broker = await openMemory('policies');
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        broker.subscribe({ topics: closed, purpose: 'billing', handler: () => Promise.resolve() }),
      ),
      'leyyo.core.messaging.not-allowed',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => {
        broker.declare(closed);
        return Promise.resolve();
      }),
      'leyyo.core.messaging.not-allowed',
    );
    broker.declare(mine);
    const subscription = await broker.subscribe({
      topics: [mine],
      purpose: 'billing',
      handler: () => Promise.resolve(),
    });
    await broker.publish(closed, { data: { id: 1 } });
    await broker.drain();
    await testTool.settle();
    testMatch.like(declared, [
      { role: 'writer', target: 'orders.order-paid', policy: mine },
      { role: 'reader', target: 'orders.order-paid', policy: mine },
    ]);
    await subscription.stop();
    await broker.close();
    messagingHookTool.$testReset();
  });

  test('[broker-t165] a command of the hub pauses a reader and a resume starts it again', async () => {
    const changes: string[] = [];
    brokers.hook({
      endpointPaused: (e) => void changes.push(`paused ${e.target} ${e.change?.reason ?? ''}`),
      endpointResumed: (e) => void changes.push(`resumed ${e.target}`),
    });
    const broker = await openMemory('pausing');
    const got: number[] = [];
    const subscription = await broker.subscribe({
      topics: ['orders.order-created', 'orders.order-paid'],
      purpose: 'billing',
      handler: (message) => {
        got.push((message.data as { id: number }).id);
        return Promise.resolve();
      },
    });
    await broker.$leyyo.pauseReaders({ target: 'orders.order-paid', reason: 'downstream is down' });
    await broker.$leyyo.pauseReaders({ target: 'orders.order-paid' });
    await broker.publish('orders.order-created', { data: { id: 1 } });
    await broker.drain();
    await broker.$leyyo.resumeReaders({ source: 'another-broker' });
    await broker.$leyyo.resumeReaders({ source: 'pausing' });
    await broker.publish('orders.order-created', { data: { id: 2 } });
    await broker.drain();
    await testTool.settle();
    assert.ok(!got.includes(1));
    assert.ok(got.includes(2));
    testMatch.same(changes, [
      'paused orders.order-created downstream is down',
      'paused orders.order-paid downstream is down',
      'resumed orders.order-created',
      'resumed orders.order-paid',
    ]);
    await subscription.stop();
    await broker.close();
  });
});

describe('what hooks never get or do', () => {
  test('[broker-t410] .native(...) is never sent, and a hook that throws or never answers neither delays nor fails the broker', async () => {
    const opened: SourceOpened[] = [];
    brokers.hook({ opened: (e) => void opened.push(e) });
    brokers.hook({
      opened: () => {
        throw new Error('hook down');
      },
      closed: () => Promise.reject(new Error('hook down')),
    });
    brokers.hook({ opened: () => new Promise<void>(() => undefined) });
    const broker = SecretMemory.createSecret('native').configure({ user: 'leyyo' }).attach();
    // The memory driver takes no library options; set them as a driver's constructor does with
    // what `.native(...)` gave.
    (broker as unknown as { _libraryGiven: unknown })._libraryGiven = {
      password: 'native-only-secret',
    };
    const started = Date.now();
    await broker.connect();
    assert.equal(broker.isConnected, true);
    await broker.publish('orders.order-created', { data: 1 });
    await broker.close();
    assert.ok(Date.now() - started < 1000);
    await testTool.settle();
    assert.equal(opened.length, 1);
    assert.equal(opened[0]?.hasNative, true);
    assert.ok(!JSON.stringify(opened[0]).includes('native-only-secret'));
  });

  test('[broker-t411] the replier answers on leyyo.{channel}.reply, never on the reply-to of the request', async () => {
    const broker = await openMemory();
    let calls = 0;
    await brokerHookReplier(broker, { group: 'scheduler-server' }).answer('scheduler.jobs', () => {
      calls += 1;
      return Promise.resolve({ jobs: [] });
    });
    const inner = broker as unknown as {
      send(topic: string, messages: readonly unknown[]): Promise<void>;
    };
    await inner.send('leyyo.scheduler.jobs', [
      {
        value: JSON.stringify({}),
        headers: {
          [HOOK_REQUEST_ID_HEADER]: 'r-1',
          [HOOK_REPLY_TO_HEADER]: 'leyyo.billing.redirected',
        },
      },
    ]);
    await broker.drain();
    await testTool.settle();
    assert.equal(calls, 1);
    const reply = broker.native
      .get('leyyo.scheduler.jobs.reply')
      ?.filter((m) => m.headers[HOOK_REQUEST_ID_HEADER] === 'r-1');
    assert.equal(reply?.length, 1);
    assert.equal(broker.native.get('leyyo.billing.redirected')?.length ?? 0, 0);
  });

  test('[broker-t412] the leyyo.* topics of Leyyo itself are never reported as endpoints, and their consumers are never paused', async () => {
    const endpoints: string[] = [];
    brokers.hook({
      endpointDeclared: (e) => void endpoints.push(`declared ${e.target}`),
      endpointObserved: (e) => void endpoints.push(`observed ${e.target}`),
    });
    const broker = await openMemory('own-topics');
    const got: unknown[] = [];
    const transport = brokerHookTransport(broker);
    const stop = await transport.consume('sql.opened', (data) => {
      got.push(data);
      return Promise.resolve();
    });
    await broker.$leyyo.pauseReaders({ source: 'own-topics' });
    await broker.$leyyo.pauseReaders({ target: 'leyyo.sql.opened' });
    await transport.send('sql.opened', { id: 1 });
    await broker.drain();
    await testTool.settle();
    testMatch.same(got, [{ id: 1 }]);
    testMatch.same(endpoints, []);
    await stop();
    await broker.close();
  });
});
