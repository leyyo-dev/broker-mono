import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  config,
  ConfigLoadError,
  DeveloperError,
  envSource,
  registry,
  Sealed,
  stereotypes,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import {
  BROKER_RABBITMQ_CONFIG,
  BrokerRabbitmq,
  BrokerRabbitmqConfig,
} from '@leyyo/broker-rabbitmq';
import { Connection, ConsumerStatus, type Consumer } from 'rabbitmq-client';

// The tests of [3.4] that need a server run when BROKER_RABBITMQ_URL is set.
const url = testTool.envOf('BROKER_RABBITMQ')['url'];

afterEach(() => {
  vi.restoreAllMocks();
  brokers.$testReset();
  config.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] the connection does not exist before connecting', () => {
    const broker = BrokerRabbitmq.create('early').configure({ url: 'amqp://localhost:1' }).attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(
      expect.objectContaining({ code: 'leyyo.broker.not-open' }) as DeveloperError,
    );
  });

  it('[3.1.2] connecting without the address of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const broker = BrokerRabbitmq.create('none').configure(BROKER_RABBITMQ_CONFIG).attach();
    await expect(broker.connect()).rejects.toBeInstanceOf(ConfigLoadError);
  });

  it('[3.1.3] each setup method is called once', () => {
    const setup = BrokerRabbitmq.create('twice').configure({ url: 'amqp://localhost' });
    expect(() => setup.configure({ url: 'amqp://other' })).toThrow(DeveloperError);
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached RabbitMQ broker is a `broker:rabbitmq`', () => {
    const broker = BrokerRabbitmq.create('typed').configure({ url: 'amqp://localhost' }).attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('rabbitmq');
  });
});

describe('[3.3] config', () => {
  it('[3.3.1] the main broker reads BROKER_RABBITMQ_*, another name its own keys', () => {
    process.env['BROKER_RABBITMQ_URL'] = 'amqp://a';
    process.env['BROKER_RABBITMQ_JOBS_URL'] = 'amqp://b';
    process.env['BROKER_RABBITMQ_JOBS_CONCURRENCY'] = '4';
    try {
      const main = BrokerRabbitmq.create().configure(BROKER_RABBITMQ_CONFIG).attach();
      const jobs = BrokerRabbitmq.create('jobs').configure(BROKER_RABBITMQ_CONFIG).attach();
      config.load({ sources: [envSource()] });
      expect(main.$leyyo.options().url).toBe('amqp://a');
      expect(jobs.$leyyo.options()).toMatchObject({ url: 'amqp://b', concurrency: 4 });
    } finally {
      delete process.env['BROKER_RABBITMQ_URL'];
      delete process.env['BROKER_RABBITMQ_JOBS_URL'];
      delete process.env['BROKER_RABBITMQ_JOBS_CONCURRENCY'];
    }
  });
});

describe('[3.4] errors of the client', () => {
  it('[3.4.1] an error event of the connection is logged, never thrown', async () => {
    // Taken as connected, so no server is needed; the client keeps trying in the background.
    vi.spyOn(Connection.prototype, 'onConnect').mockResolvedValue(undefined);
    const broker = BrokerRabbitmq.create('refused')
      .configure({ url: 'amqp://127.0.0.1:1' })
      .attach();
    await broker.connect();
    try {
      expect(() => broker.native.emit('error', new Error('connection reset'))).not.toThrow();
      await expect(broker.ping()).rejects.toBeDefined();
    } finally {
      await broker.close();
    }
  });

  it.skipIf(url === undefined)(
    '[3.4.2] errors of the consumer and the connection after start are logged, never thrown',
    async () => {
      // Calls through; its results are the consumers the broker made.
      const create = vi.spyOn(Connection.prototype, 'createConsumer');
      const broker = BrokerRabbitmq.create('errors')
        .configure({ url: url ?? '' })
        .attach();
      await broker.connect();
      const subscription = await broker.subscribe({
        topics: 'tests.client-errors',
        purpose: 'client-errors',
        isBroadcast: true,
        handler: () => Promise.resolve(),
      });
      try {
        const consumers = create.mock.results.map((i) => i.value as Consumer);
        expect(consumers).toHaveLength(1);
        expect(() => consumers[0]?.emit('error', new Error('basic.cancel'))).not.toThrow();
        expect(() => broker.native.emit('error', new Error('connection reset'))).not.toThrow();
        await expect(broker.ping()).resolves.toBeUndefined();
      } finally {
        await subscription.stop();
        await broker.native.exchangeDelete({ exchange: 'tests.client-errors' });
        await broker.close();
      }
    },
    15_000,
  );
});

describe('[3.5] opening', () => {
  it('[3.5.1] a server that cannot be reached fails the open within the connect timeout', async () => {
    const broker = BrokerRabbitmq.create('unreachable')
      .configure({ url: 'amqp://127.0.0.1:1' })
      .native({ connectionTimeout: 300 })
      .attach();
    const startedAt = Date.now();
    await expect(broker.connect()).rejects.toBeDefined();
    expect(Date.now() - startedAt).toBeLessThan(3000);
    expect(broker.isConnected).toBe(false);
  }, 10_000);
});

describe('[3.6] sealed fields', () => {
  it('[3.6.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerRabbitmqConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    expect(sealed).toEqual(['url']);
  });
});

describe('[3.7] delivery limit', () => {
  /** A broker whose publisher is a fake that records what it sends. */
  function fakePublisher(options: Record<string, unknown> = {}): {
    readonly broker: BrokerRabbitmq;
    readonly sent: { envelope: Record<string, unknown>; body: unknown }[];
  } {
    const broker = BrokerRabbitmq.create(`limit${String(Math.random()).slice(2, 8)}`)
      .configure({ url: 'amqp://127.0.0.1:1', ...options })
      .attach();
    const sent: { envelope: Record<string, unknown>; body: unknown }[] = [];
    (broker as unknown as { _connected: unknown })._connected = {
      publisher: {
        send: (envelope: Record<string, unknown>, body: unknown) => {
          sent.push({ envelope, body });
          return Promise.resolve();
        },
      },
    };
    return { broker, sent };
  }

  /** Calls the private `_handleMessage` with a message of a quorum queue. */
  function handle(
    broker: BrokerRabbitmq,
    exchange: string,
    deliveryCount: number | undefined,
    onMessage: () => Promise<void>,
  ): Promise<unknown> {
    const message = {
      exchange,
      messageId: 'm-1',
      contentType: 'application/json',
      rawBody: Buffer.from('{"orderId":1}'),
      headers: {
        'data-version': '1',
        authorization: 'Bearer secret',
        ...(deliveryCount === undefined ? {} : { 'x-delivery-count': deliveryCount }),
      },
    };
    return (
      broker as unknown as {
        _handleMessage(q: string, m: unknown, o: unknown): Promise<unknown>;
      }
    )._handleMessage('orders-service.billing', message, {
      group: 'orders-service.billing',
      onMessage,
    });
  }

  const failing = (): Promise<void> => Promise.reject(new Error('still running'));

  it('[3.7.1] a message not handled before its last delivery is given back to the queue', async () => {
    const { broker, sent } = fakePublisher();
    await expect(handle(broker, 'orders.order-placed', undefined, failing)).rejects.toThrow(
      'still running',
    );
    await expect(handle(broker, 'orders.order-placed', 18, failing)).rejects.toThrow(
      'still running',
    );
    expect(sent).toEqual([]);
  });

  it('[3.7.2] on its last delivery it goes to the dead letters of its topic, without credentials', async () => {
    const { broker, sent } = fakePublisher();
    await expect(handle(broker, 'orders.order-placed', 19, failing)).resolves.toBe(
      ConsumerStatus.ACK,
    );
    expect(sent).toHaveLength(1);
    expect(sent[0]?.envelope['exchange']).toBe('orders.order-placed.dlq');
    expect(sent[0]?.envelope['headers']).toMatchObject({
      'dlq-error': 'Error',
      'dlq-attempts': '20',
      'dlq-topic': 'orders.order-placed',
    });
    expect(JSON.stringify(sent[0]?.envelope)).not.toContain('secret');
    expect(JSON.stringify(sent[0]?.envelope)).not.toContain('x-delivery-count');
  });

  it('[3.7.3] a dead letter on its last delivery goes back to its queue as a new message', async () => {
    const { broker, sent } = fakePublisher({ deliveryLimit: 5 });
    await expect(handle(broker, 'orders.order-placed.dlq', 4, failing)).resolves.toBe(
      ConsumerStatus.ACK,
    );
    expect(sent).toHaveLength(1);
    expect(sent[0]?.envelope).toMatchObject({ exchange: '', routingKey: 'orders-service.billing' });
    expect(sent[0]?.envelope['headers']).not.toHaveProperty('x-delivery-count');
  });

  it('[3.7.4] a deliveryLimit out of its range is a developer error', () => {
    const { broker } = fakePublisher({ deliveryLimit: 0 });
    (broker as unknown as { _connected: unknown })._connected = { client: {} };
    expect(() =>
      (broker as unknown as { consume(o: unknown): Promise<unknown> }).consume({
        group: 'g',
        topics: ['orders.order-placed'],
      }),
    ).toThrow(DeveloperError);
  });
});
