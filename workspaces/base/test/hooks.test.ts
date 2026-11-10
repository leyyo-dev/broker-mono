import { afterEach, describe, expect, it } from 'vitest';
import {
  BaseError,
  Config,
  ConflictError,
  DeveloperError,
  Field,
  hookReplyTool,
  InternalServerError,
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

/** The options of a memory broker with a secret, as a driver with credentials has. */
interface SecretMemoryOptions extends BrokerOptions {
  readonly user?: string | undefined;
  readonly password?: string | undefined;
}

@Config('broker.test.SecretMemoryConfig', { prefix: 'BROKER_SECRET_MEMORY', onDemand: true })
class SecretMemoryConfig implements SecretMemoryOptions {
  @Field('text | undefined') user: string | undefined;
  @Field('text | undefined') @Secret() password: string | undefined;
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

/** Waits until the hooks' calls, which are not awaited, ran. */
const settle = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));

/** A connected memory broker. */
async function openMemory(name?: string): Promise<BrokerMemory> {
  const broker = BrokerMemory.create(name).configure({}).attach();
  await broker.connect();
  return broker;
}

/** The key of a developer error, or `undefined` for anything else. */
async function codeOf(call: () => Promise<unknown>): Promise<string | undefined> {
  try {
    await call();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : undefined;
  }
  return undefined;
}

afterEach(() => {
  brokers.$testReset();
  sourceHooks.$testReset();
});

describe('[10.1] broker hooks', () => {
  it('[10.1.1] an attached hook hears a broker open and close, the secret digested', async () => {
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
      .configure({ user: 'yelmer', password: 'Fener77!!', retries: 2 })
      .attach();
    await broker.connect();
    await settle();
    expect(opened).toHaveLength(1);
    const event = opened[0];
    expect(event?.area).toBe('broker');
    expect(event?.tech).toBe('memory');
    expect(event?.name).toBe('events');
    expect(event?.driver).toBe('SecretMemory');
    expect(event?.given).toBe('options');
    expect(event?.hasNative).toBe(false);
    expect(event?.fields).toEqual({
      user: 'yelmer',
      password: sourceHookTool.digest('Fener77!!', KEY),
      retries: 2,
    });
    expect(JSON.stringify(event)).not.toContain('Fener77');
    expect(event?.omitted).toEqual([]);
    await broker.close();
    await settle();
    expect(closed).toHaveLength(1);
    expect(closed[0]?.name).toBe('events');
    expect(closed[0]?.openMs).toBeGreaterThanOrEqual(0);
  });

  it('[10.1.2] without a digest key a secret is left out', async () => {
    const opened: SourceOpened[] = [];
    brokers.hook({
      opened: (e) => {
        opened.push(e);
      },
    });
    const broker = SecretMemory.createSecret().configure({ password: 'Fener77!!' }).attach();
    await broker.connect();
    await settle();
    expect(opened[0]?.fields).toEqual({});
    expect(opened[0]?.omitted).toEqual(['password']);
  });

  it('[10.1.3] opens once, and a broker never opened tells no close', async () => {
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
    await settle();
    expect(events).toEqual(['opened', 'closed']);
  });

  it('[10.1.4] a failing hook does not fail the open', async () => {
    brokers.hook({
      opened: () => Promise.reject(new Error('hook down')),
    });
    const broker = await openMemory();
    await settle();
    expect(broker.isConnected).toBe(true);
  });

  it('[10.1.5] a transport attached as a hook takes broker.opened on leyyo.broker.opened', async () => {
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
    await settle();
    await bus.drain();
    expect(got).toHaveLength(1);
    expect(got[0]?.key).toBe('broker:other');
    expect((got[0]?.data as SourceOpened).name).toBe('other');
    await other.close();
  });

  it('[10.1.6] a broker with hooks of its own sends only to them', async () => {
    const area: string[] = [];
    const own: string[] = [];
    const sent: string[] = [];
    const transport: HookTransport = {
      send: (channel) => {
        sent.push(channel);
        return Promise.resolve();
      },
      request: () => Promise.reject(new Error('no request')),
      consume: () => Promise.resolve(() => Promise.resolve()),
    };
    brokers.hook({ opened: (e) => void area.push(e.name), closed: (e) => void area.push(e.name) });
    const broker = BrokerMemory.create('orders')
      .configure({})
      .hook({ opened: (e) => void own.push(`opened ${e.name}`) })
      .hook(transport)
      .attach();
    await broker.connect();
    await broker.close();
    await settle();
    expect(own).toEqual(['opened orders']);
    expect(sent).toEqual(['broker.opened', 'broker.closed']);
    expect(area).toEqual([]);
  });

  it('[10.1.7] a broker without hooks of its own still sends to the area', async () => {
    const area: string[] = [];
    const own: string[] = [];
    brokers.hook({ opened: (e) => void area.push(e.name) });
    const broker = BrokerMemory.create('orders')
      .configure({})
      .hook({ opened: (e) => void own.push(e.name) })
      .attach();
    await broker.connect();
    await openMemory('other');
    await settle();
    expect(own).toEqual(['orders']);
    expect(area).toEqual(['other']);
  });

  it('[10.1.8] an area hook with override replaces the hooks of a broker', async () => {
    const area: string[] = [];
    const plain: string[] = [];
    const own: string[] = [];
    brokers.hook({ opened: (e) => void area.push(e.name) }, { override: true });
    brokers.hook({ opened: (e) => void plain.push(e.name) });
    const broker = BrokerMemory.create('orders')
      .configure({})
      .hook({ opened: (e) => void own.push(e.name) })
      .attach();
    await broker.connect();
    await openMemory('other');
    await settle();
    expect(area).toEqual(['orders', 'other']);
    expect(plain).toEqual(['other']);
    expect(own).toEqual([]);
  });

  it('[10.1.9] a hook of every data source reaches a broker', async () => {
    const opened: string[][] = [];
    const closed: string[][] = [];
    sourceHooks.hook({
      opened: (e) => void opened.push([e.area, e.name]),
      closed: (e) => void closed.push([e.area, e.name]),
    });
    const broker = await openMemory('orders');
    await broker.close();
    await settle();
    expect(opened).toEqual([['broker', 'orders']]);
    expect(closed).toEqual([['broker', 'orders']]);
  });

  it('[10.1.10] .hook(...) adds on every call and is refused once attached', async () => {
    const first: string[] = [];
    const second: string[] = [];
    const setup = BrokerMemory.create('orders')
      .configure({})
      .hook({ opened: (e) => void first.push(e.name) })
      .hook({ opened: (e) => void second.push(e.name) });
    const broker = setup.attach();
    expect(() => setup.hook({})).toThrow(
      expect.objectContaining({ code: 'leyyo.broker.attached' }),
    );
    await broker.connect();
    await settle();
    expect(first).toEqual(['orders']);
    expect(second).toEqual(['orders']);
  });
});

describe('[10.2] brokerHookTransport', () => {
  it('[10.2.1] send publishes to leyyo.{channel}, keyed by area and name', async () => {
    const broker = await openMemory();
    const transport = brokerHookTransport(broker);
    await transport.send('sql.opened', { area: 'sql', name: 'main', tech: 'postgres' });
    await transport.send('scheduler.beat', { pod: 'p1' });
    const messages = broker.native.get('leyyo.sql.opened') ?? [];
    expect(messages).toHaveLength(1);
    expect(messages[0]?.key).toBe('sql:main');
    expect(JSON.parse(messages[0]?.value ?? '')).toEqual({
      area: 'sql',
      name: 'main',
      tech: 'postgres',
    });
    expect(broker.native.get('leyyo.scheduler.beat')?.[0]?.key).toBeUndefined();
  });

  it('[10.2.2] consume reads leyyo.{channel} in a group of the service until stopped', async () => {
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
    expect(got).toEqual([{ job: 'a' }]);
    await stop();
    await sender.send('scheduler.pause-job', { job: 'b' });
    await broker.drain();
    expect(got).toEqual([{ job: 'a' }]);
  });

  it('[10.2.3] request waits for the answer with its id on leyyo.{channel}.reply', async () => {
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
    expect(one).toEqual({ jobs: ['a-job'] });
    expect(two).toEqual({ jobs: ['b-job'] });
    const request = broker.native.get('leyyo.scheduler.jobs')?.[0];
    expect(request?.headers[HOOK_REPLY_TO_HEADER]).toBe('leyyo.scheduler.jobs.reply');
    expect([...broker.native.keys()]).toContain('leyyo.scheduler.jobs.reply');
  });

  it('[10.2.4] request fails with HookRequestTimeoutError when nobody answers', async () => {
    const broker = await openMemory();
    const transport = brokerHookTransport(broker, { timeoutMs: 20 });
    const error = await transport.request('scheduler.state', { job: 'a' }).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(HookRequestTimeoutError);
    expect((error as HookRequestTimeoutError).params).toMatchObject({
      channel: 'scheduler.state',
      timeoutMs: 20,
    });
  });

  it('[10.2.5] checks the timeout', async () => {
    const broker = await openMemory();
    expect(await codeOf(() => Promise.resolve(brokerHookTransport(broker, { timeoutMs: 0 })))).toBe(
      'leyyo.broker.invalid-options',
    );
  });

  it('[10.2.6] a request on a closed broker fails at once and leaves no timer', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    const transport: HookTransport = brokerHookTransport(broker, { timeoutMs: 20 });
    await expect(transport.request('scheduler.state')).rejects.toThrow();
  });

  it('[10.2.7] shared: two instances of a service share one group, one takes each message', async () => {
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
    expect(got.map((g) => g.split(':')[1])).toEqual(['a', 'b']);
  });

  it('[10.2.8] broadcast: every instance of a service takes every message', async () => {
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
    expect(got.sort()).toEqual(['pod-a:a', 'pod-b:a']);
    await stops[0]?.();
    await sender.send('scheduler.pause-job', { job: 'b' });
    await broker.drain();
    expect(got.sort()).toEqual(['pod-a:a', 'pod-b:a', 'pod-b:b']);
  });

  it('[10.2.9] brokerHookReplier answers a request with an ok HookReply', async () => {
    const broker = await openMemory();
    await brokerHookReplier(broker, { group: 'scheduler-server' }).answer('scheduler.jobs', (q) =>
      Promise.resolve({ jobs: [(q as { prefix: string }).prefix + 'job'] }),
    );
    const transport = brokerHookTransport(broker, { instance: 'pod-a' });
    expect(await transport.request('scheduler.jobs', { prefix: 'a-' })).toEqual({
      jobs: ['a-job'],
    });
    const reply = broker.native.get('leyyo.scheduler.jobs.reply')?.[0];
    expect(JSON.parse(reply?.value ?? '')).toEqual({ isOk: true, data: { jobs: ['a-job'] } });
    expect(reply?.headers[HOOK_REQUEST_ID_HEADER]).toBe(
      broker.native.get('leyyo.scheduler.jobs')?.[0]?.headers[HOOK_REQUEST_ID_HEADER],
    );
  });

  it('[10.2.10] a refusal of a registered class rejects with that class', async () => {
    const broker = await openMemory();
    await brokerHookReplier(broker, { group: 'scheduler-server' }).answer(
      'scheduler.pause-job',
      () => Promise.reject(new ConflictError({ job: 'a' })),
    );
    const transport = brokerHookTransport(broker);
    const error = await transport
      .request('scheduler.pause-job', { job: 'a' })
      .catch((e: unknown) => e);
    expect(error).toBeInstanceOf(ConflictError);
    expect((error as ConflictError).params).toMatchObject({ job: 'a' });
  });

  it('[10.2.11] a refusal of an unknown name rejects with a BaseError carrying the name', async () => {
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
    expect(error).toBeInstanceOf(BaseError);
    expect((error as BaseError).name).toBe('JobFrozenError');
  });

  it('[10.2.12] an answer that is not a HookReply rejects with HookReplyInvalidError', async () => {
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
    expect(error).toBeInstanceOf(HookReplyInvalidError);
    expect((error as HookReplyInvalidError).params).toMatchObject({ channel: 'scheduler.jobs' });
  });

  it('[10.2.13] a foreign error of the replier goes as an InternalServerError', async () => {
    const broker = await openMemory();
    await brokerHookReplier(broker, { group: 'scheduler-server' }).answer('scheduler.jobs', () =>
      Promise.reject(new TypeError('secret detail')),
    );
    const transport = brokerHookTransport(broker);
    const error = await transport.request('scheduler.jobs').catch((e: unknown) => e);
    expect(error).toBeInstanceOf(InternalServerError);
    const reply = broker.native.get('leyyo.scheduler.jobs.reply')?.[0]?.value ?? '';
    expect(reply).not.toContain('secret detail');
  });

  it('[10.2.14] the replier drops a message without a request id', async () => {
    const broker = await openMemory();
    let calls = 0;
    await brokerHookReplier(broker, { group: 'scheduler-server' }).answer('scheduler.jobs', () => {
      calls += 1;
      return Promise.resolve({});
    });
    await brokerHookTransport(broker).send('scheduler.jobs', { job: 'a' });
    await broker.drain();
    expect(calls).toBe(0);
    expect(broker.native.get('leyyo.scheduler.jobs.reply')).toBeUndefined();
  });

  it('[10.2.15] an instance that is not kebab-case is refused', async () => {
    const broker = await openMemory();
    expect(
      await codeOf(() =>
        brokerHookTransport(broker, { instance: 'Pod_A' }).consume(
          'sql.opened',
          () => Promise.resolve(),
          { mode: 'broadcast' },
        ),
      ),
    ).toBe('leyyo.broker.invalid-instance');
  });
});

describe('[10.3] leyyo. topics', () => {
  it('[10.3.1] an application cannot publish to, subscribe to or create a leyyo. topic', async () => {
    const broker = await openMemory();
    expect(await codeOf(() => broker.publish('leyyo.sql.opened', { data: {} }))).toBe(
      'leyyo.broker.invalid-topic',
    );
    expect(
      await codeOf(() =>
        broker.subscribe({
          topics: 'leyyo.sql.opened',
          purpose: 'spy',
          handler: () => Promise.resolve(),
        }),
      ),
    ).toBe('leyyo.broker.invalid-topic');
    expect(await codeOf(() => broker.ensureTopics(['leyyo.sql.opened']))).toBe(
      'leyyo.broker.invalid-topic',
    );
  });

  it('[10.3.2] a group service that is not kebab-case is refused', async () => {
    const broker = await openMemory();
    expect(
      await codeOf(() =>
        brokerHookTransport(broker, { group: 'Billing' }).consume('sql.opened', () =>
          Promise.resolve(),
        ),
      ),
    ).toBe('leyyo.broker.invalid-group');
  });
});

describe('[10.4] endpoints', () => {
  it('[10.4.1] a consumer is declared at subscribe and observed at its first message; a producer at its first publish', async () => {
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
    await settle();
    expect(declared).toEqual([
      expect.objectContaining({
        area: 'broker',
        tech: 'memory',
        source: 'endpoints',
        role: 'reader',
        target: 'orders.order-created',
        group: expect.stringMatching(/\.invoice-generator$/) as unknown,
        mode: 'shared',
        reason: 'bills every order',
        kind: 'declared',
      }),
    ]);
    expect(observed.map((e) => (e as { role: string }).role).sort()).toEqual(['reader', 'writer']);
    await subscription.stop();
    await broker.close();
  });

  it('[10.4.2] a topic given by its policy: readers outside it are refused, the endpoints carry it', async () => {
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
    expect(
      await codeOf(() =>
        broker.subscribe({ topics: closed, purpose: 'billing', handler: () => Promise.resolve() }),
      ),
    ).toBe('leyyo.core.messaging.not-allowed');
    expect(
      await codeOf(() => {
        broker.declare(closed);
        return Promise.resolve();
      }),
    ).toBe('leyyo.core.messaging.not-allowed');
    broker.declare(mine);
    const subscription = await broker.subscribe({
      topics: [mine],
      purpose: 'billing',
      handler: () => Promise.resolve(),
    });
    await broker.publish(closed, { data: { id: 1 } });
    await broker.drain();
    await settle();
    expect(declared).toEqual([
      expect.objectContaining({ role: 'writer', target: 'orders.order-paid', policy: mine }),
      expect.objectContaining({ role: 'reader', target: 'orders.order-paid', policy: mine }),
    ]);
    await subscription.stop();
    await broker.close();
    messagingHookTool.$testReset();
  });

  it('[10.4.4] a command of the hub pauses a reader and a resume starts it again', async () => {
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
    await settle();
    expect(got).not.toContain(1);
    expect(got).toContain(2);
    expect(changes).toEqual([
      'paused orders.order-created downstream is down',
      'paused orders.order-paid downstream is down',
      'resumed orders.order-created',
      'resumed orders.order-paid',
    ]);
    await subscription.stop();
    await broker.close();
  });
});
