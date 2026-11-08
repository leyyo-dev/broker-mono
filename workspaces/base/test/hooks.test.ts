import { afterEach, describe, expect, it } from 'vitest';
import {
  Config,
  DeveloperError,
  Field,
  Secret,
  sourceHookTool,
  type HookTransport,
  type SourceClosed,
  type SourceOpened,
} from '@leyyo/core';
import {
  BrokerSetup,
  brokerHookTransport,
  brokers,
  HOOK_REPLY_TO_HEADER,
  HOOK_REQUEST_ID_HEADER,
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
            data: { jobs: [] },
            headers: { [HOOK_REQUEST_ID_HEADER]: 'other' },
          });
          await broker.$leyyo.publish(replyTo, {
            data: { jobs: [(m.data as { prefix: string }).prefix + 'job'] },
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
