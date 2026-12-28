import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { EventEmitter, getEventListeners } from 'node:events';
import {
  config,
  ConfigLoadError,
  DeveloperError,
  registry,
  Sealed,
  stereotypes,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerAuthenticationError,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  brokers,
  BrokerTimeoutError,
  BrokerUnavailableError,
} from '@leyyo/broker';
import {
  BROKER_RABBITMQ_CONFIG,
  BrokerRabbitmq,
  BrokerRabbitmqConfig,
} from '@leyyo/broker-rabbitmq';
import { Connection, ConsumerStatus, type Consumer } from 'rabbitmq-client';

// The tests of `errors of the client` that need a server run when BROKER_RABBITMQ_URL is set.
const url = testTool.envOf('BROKER_RABBITMQ')['url'];

afterEach(() => {
  vi.restoreAllMocks();
  brokers.$testReset();
  config.$testReset();
});

describe('setup without a server', () => {
  test('[broker-t246] the connection does not exist before connecting', () => {
    const broker = BrokerRabbitmq.create('early').configure({ url: 'amqp://localhost:1' }).attach();
    assert.equal(broker.isConnected, false);
    assert.throws(() => broker.native, testMatch.error({ code: 'leyyo.broker.not-open' }));
  });

  test('[broker-t247] connecting without the address of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const broker = BrokerRabbitmq.create('none').configure(BROKER_RABBITMQ_CONFIG).attach();
    await assert.rejects(broker.connect(), ConfigLoadError);
  });

  test('[broker-t248] each setup method is called once', () => {
    const setup = BrokerRabbitmq.create('twice').configure({ url: 'amqp://localhost' });
    assert.throws(() => setup.configure({ url: 'amqp://other' }), DeveloperError);
  });
});

describe('stereotype', () => {
  test('[broker-t249] an attached RabbitMQ broker is a `broker:rabbitmq`', () => {
    const broker = BrokerRabbitmq.create('typed').configure({ url: 'amqp://localhost' }).attach();
    assert.equal(stereotypes.of(broker)?.kind, 'broker');
    assert.equal(stereotypes.of(broker)?.sub, 'rabbitmq');
  });
});

describe('config', () => {
  test('[broker-t250] the main broker reads BROKER_RABBITMQ_*, another name its own keys', () => {
    const main = BrokerRabbitmq.create().configure(BROKER_RABBITMQ_CONFIG).attach();
    const jobs = BrokerRabbitmq.create('jobs').configure(BROKER_RABBITMQ_CONFIG).attach();
    config.load({
      sources: [
        testTool.source(
          {
            BROKER_RABBITMQ_URL: 'amqp://localhost:5672',
            BROKER_RABBITMQ_JOBS_URL: 'amqp://127.0.0.1:5673',
            BROKER_RABBITMQ_JOBS_CONCURRENCY: '4',
          },
          'env',
        ),
      ],
    });
    assert.equal(main.$leyyo.options().url, 'amqp://localhost:5672');
    testMatch.like(jobs.$leyyo.options(), { url: 'amqp://127.0.0.1:5673', concurrency: 4 });
  });
});

describe('errors of the client', () => {
  test('[broker-t251] an error event of the connection is logged, never thrown', async () => {
    // Taken as connected, so no server is needed; the client keeps trying in the background.
    vi.spyOn(Connection.prototype, 'ready', 'get')
      .mockReturnValueOnce(true)
      .mockReturnValueOnce(true);
    const broker = BrokerRabbitmq.create('refused')
      .configure({ url: 'amqp://127.0.0.1:1' })
      .attach();
    await broker.connect();
    try {
      assert.doesNotThrow(() => broker.native.emit('error', new Error('connection reset')));
      await assert.rejects(broker.ping());
    } finally {
      await broker.close();
    }
  });

  test.skipIf(url === undefined)(
    '[broker-t252] errors of the consumer and the connection after start are logged, never thrown',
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
        assert.equal(consumers.length, 1);
        assert.doesNotThrow(() => consumers[0]?.emit('error', new Error('basic.cancel')));
        assert.doesNotThrow(() => broker.native.emit('error', new Error('connection reset')));
        await assert.doesNotReject(broker.ping());
      } finally {
        await subscription.stop();
        await broker.native.exchangeDelete({ exchange: 'tests.client-errors' });
        await broker.close();
      }
    },
    15_000,
  );
});

describe('opening', () => {
  test('[broker-t253] a server that cannot be reached fails the open within the connect timeout', async () => {
    const broker = BrokerRabbitmq.create('unreachable')
      .configure({ url: 'amqp://127.0.0.1:1' })
      .native({ connectionTimeout: 300 })
      .attach();
    const startedAt = Date.now();
    await assert.rejects(broker.connect(), BrokerUnavailableError);
    assert.ok(Date.now() - startedAt < 3000);
    assert.equal(broker.isConnected, false);
  }, 10_000);
});

describe('sealed fields', () => {
  test('[broker-t254] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerRabbitmqConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, ['eventLedger', 'insecure', 'url']);
  });
});

describe('delivery limit', () => {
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

  test('[broker-t255] a message not handled before its last delivery is given back to the queue', async () => {
    const { broker, sent } = fakePublisher();
    await assert.rejects(handle(broker, 'orders.order-placed', undefined, failing), {
      message: /still running/,
    });
    await assert.rejects(handle(broker, 'orders.order-placed', 18, failing), {
      message: /still running/,
    });
    testMatch.same(sent, []);
  });

  test('[broker-t256] on its last delivery it goes to the dead letters of its topic, without credentials', async () => {
    const { broker, sent } = fakePublisher();
    assert.equal(await handle(broker, 'orders.order-placed', 19, failing), ConsumerStatus.ACK);
    assert.equal(sent.length, 1);
    assert.equal(sent[0]?.envelope['exchange'], 'orders.order-placed.dlq');
    testMatch.like(sent[0].envelope['headers'], {
      'dlq-error': 'Error',
      'dlq-attempts': '20',
      'dlq-topic': 'orders.order-placed',
    });
    assert.ok(!JSON.stringify(sent[0].envelope).includes('secret'));
    assert.ok(!JSON.stringify(sent[0].envelope).includes('x-delivery-count'));
  });

  test('[broker-t257] a dead letter on its last delivery goes back to its queue as a new message', async () => {
    const { broker, sent } = fakePublisher({ deliveryLimit: 5 });
    assert.equal(await handle(broker, 'orders.order-placed.dlq', 4, failing), ConsumerStatus.ACK);
    assert.equal(sent.length, 1);
    testMatch.like(sent[0]?.envelope, { exchange: '', routingKey: 'orders-service.billing' });
    assert.ok(!('x-delivery-count' in (sent[0]?.envelope['headers'] as object)));
  });

  test('[broker-t258] a deliveryLimit out of its range is a developer error', () => {
    const { broker } = fakePublisher({ deliveryLimit: 0 });
    (broker as unknown as { _connected: unknown })._connected = { client: {} };
    assert.throws(
      () =>
        (broker as unknown as { consume(o: unknown): Promise<unknown> }).consume({
          group: 'g',
          topics: ['orders.order-placed'],
        }),
      DeveloperError,
    );
  });
});

describe('failures of the server', () => {
  test('[broker-t259] a timeout, a refused publish and a message too large fail the call only', () => {
    const broker = BrokerRabbitmq.create('limits')
      .configure({ url: 'amqp://localhost:1' })
      .attach();
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    const failure = (code: string, message = code): Error =>
      Object.assign(new Error(message), { name: 'AMQPChannelError', code });
    assert.ok(map(failure('TIMEOUT')) instanceof BrokerTimeoutError);
    const refused = map(failure('NACK', 'message rejected by server'));
    assert.ok(refused instanceof BrokerQuotaError);
    assert.equal(refused.params['$status'], 429);
    assert.ok(
      map(
        failure(
          'PRECONDITION_FAILED',
          'PRECONDITION_FAILED - message size 200000000 is larger than configured max size 134217728',
        ),
      ) instanceof BrokerMessageTooLargeError,
    );
    assert.ok(
      map(failure('PRECONDITION_FAILED', 'PRECONDITION_FAILED - inequivalent arg')) instanceof
        BrokerUnavailableError,
    );
    assert.ok(map(failure('CH_CLOSE', 'channel is closed')) instanceof BrokerUnavailableError);
  });
});

describe('the health check and refused grants', () => {
  test('[broker-t260] the health check declares amq.fanout passively; ACCESS_REFUSED and NOT_ALLOWED are BrokerAuthenticationError', async () => {
    const broker = BrokerRabbitmq.create('pinged')
      .configure({ url: 'amqp://localhost:1' })
      .attach();
    const inner = broker as unknown as { _connected: unknown };
    const asked: unknown[] = [];
    const connection = {
      ready: true,
      exchangeDeclare: (params: unknown) => {
        asked.push(params);
        return Promise.resolve();
      },
    };
    inner._connected = { publisher: {}, client: connection, outlet: connection };
    try {
      await broker.ping();
      // The consuming and the publishing connection.
      const question = { exchange: 'amq.fanout', passive: true };
      testMatch.same(asked, [question, question]);
    } finally {
      inner._connected = undefined;
    }
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    for (const code of ['ACCESS_REFUSED', 'NOT_ALLOWED']) {
      assert.ok(
        map(Object.assign(new Error('refused'), { code })) instanceof BrokerAuthenticationError,
        code,
      );
    }
  });
});

describe('a consumer the server never makes ready', () => {
  test('[broker-t261] past the call limit it is closed, never left trying in the background', async () => {
    const broker = BrokerRabbitmq.create('never-ready')
      .configure({ url: 'amqp://127.0.0.1:1' })
      .attach();
    const consumer = Object.assign(new EventEmitter(), {
      closed: 0,
      close(): Promise<void> {
        this.closed++;
        return Promise.resolve();
      },
    });
    (broker as unknown as { _connected: unknown })._connected = {
      client: { createConsumer: () => consumer },
    };
    const limit = new AbortController();
    try {
      const consuming = (
        broker as unknown as { consume(options: object): Promise<unknown> }
      ).consume({
        group: 'orders-service.billing',
        topics: ['orders.order-placed'],
        isBroadcast: false,
        signal: limit.signal,
        onMessage: () => Promise.resolve(),
      });
      limit.abort(
        new BrokerTimeoutError({ connection: 'never-ready', op: 'subscribe', timeoutMs: 1 }),
      );
      await assert.rejects(consuming, BrokerTimeoutError);
      assert.equal(consumer.closed, 1);
      // A late ready of the client changes nothing; only the permanent error listener is left.
      consumer.emit('ready');
      assert.equal(consumer.listenerCount('ready'), 0);
      assert.equal(consumer.listenerCount('error'), 1);
      assert.equal(getEventListeners(limit.signal, 'abort').length, 0);
    } finally {
      (broker as unknown as { _connected: unknown })._connected = undefined;
    }
  });
});

describe('the channel of running messages', () => {
  test('[broker-t262] a channel that closes under a running message loses its lease: the handler is told, nothing is dead-lettered', async () => {
    const broker = BrokerRabbitmq.create('channel-lost')
      .configure({ url: 'amqp://127.0.0.1:1', deliveryLimit: 1 })
      .attach();
    const channel = new EventEmitter();
    const consumer = Object.assign(new EventEmitter(), {
      _ch: channel,
      close: () => Promise.resolve(),
    });
    let handle: (message: object) => Promise<unknown> = () => Promise.resolve();
    const sent: unknown[] = [];
    (broker as unknown as { _connected: unknown })._connected = {
      client: {
        createConsumer: (_options: object, handler: (message: object) => Promise<unknown>) => {
          handle = handler;
          setImmediate(() => consumer.emit('ready'));
          return consumer;
        },
      },
      publisher: {
        send: (...args: unknown[]) => {
          sent.push(args);
          return Promise.resolve();
        },
      },
    };
    const reasons: unknown[] = [];
    try {
      await (broker as unknown as { consume(options: object): Promise<unknown> }).consume({
        group: 'orders-service.billing',
        topics: ['orders.order-placed'],
        isBroadcast: false,
        onMessage: (_topic: string, wire: { leaseLost?: AbortSignal }) =>
          new Promise<void>((_resolve, reject) => {
            wire.leaseLost?.addEventListener('abort', () => {
              reasons.push(wire.leaseLost?.reason as unknown);
              reject(wire.leaseLost?.reason as Error);
            });
          }),
      });
      const handled = handle({
        exchange: 'orders.order-placed',
        rawBody: Buffer.from('{}'),
        // Its last delivery: without the lease it would go to the dead letters.
        headers: { 'x-delivery-count': 5 },
      }).catch((e: unknown) => e);
      channel.emit('close');
      const result = await handled;
      assert.equal(reasons.length, 1);
      assert.ok(reasons[0] instanceof BrokerUnavailableError);
      assert.ok(result instanceof BrokerUnavailableError);
      testMatch.same(sent, []);
      assert.equal(channel.listenerCount('close'), 0);
    } finally {
      (broker as unknown as { _connected: unknown })._connected = undefined;
    }
  });
});
