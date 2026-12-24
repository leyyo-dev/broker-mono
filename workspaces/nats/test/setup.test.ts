import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  config,
  ConfigLoadError,
  DeveloperError,
  logger,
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
import { BROKER_NATS_CONFIG, BrokerNats, BrokerNatsConfig, natsCall } from '@leyyo/broker-nats';
import { JetStreamApiError } from '@nats-io/jetstream';
import { ClosedConnectionError, InvalidArgumentError, TimeoutError } from '@nats-io/transport-node';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

describe('setup without a server', () => {
  test('[broker-t224] the connection does not exist before connecting', () => {
    const broker = BrokerNats.create('early')
      .configure({ servers: ['localhost:1'] })
      .attach();
    assert.equal(broker.isConnected, false);
    assert.throws(() => broker.native, testMatch.error({ code: 'leyyo.broker.not-open' }));
  });

  test('[broker-t225] connecting without the servers of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const broker = BrokerNats.create('none').configure(BROKER_NATS_CONFIG).attach();
    await assert.rejects(broker.connect(), ConfigLoadError);
  });

  test('[broker-t226] a stream is named after its topic, without dots', () => {
    assert.equal(BrokerNats.streamOf('orders.order-created.dlq'), 'orders_order-created_dlq');
  });

  test('[broker-t227] the connection pings every 20 s and drops after 2 unanswered pings; .native(...) wins', () => {
    const optionsOf = (broker: BrokerNats): Record<string, unknown> =>
      (broker as unknown as { _connectOptions(): Record<string, unknown> })._connectOptions();
    const plain = BrokerNats.create('pinging')
      .configure({ servers: ['localhost:1'] })
      .attach();
    const own = optionsOf(plain);
    assert.equal(own['pingInterval'], 20_000);
    assert.equal(own['maxPingOut'], 2);
    assert.equal(own['maxReconnectAttempts'], -1);
    const tuned = BrokerNats.create('tuned')
      .configure({ servers: ['localhost:1'] })
      .native({ pingInterval: 5_000, maxPingOut: 3 })
      .attach();
    const native = optionsOf(tuned);
    assert.equal(native['pingInterval'], 5_000);
    assert.equal(native['maxPingOut'], 3);
  });
});

describe('stereotype', () => {
  test('[broker-t228] an attached NATS broker is a `broker:nats`', () => {
    const broker = BrokerNats.create('typed')
      .configure({ servers: ['localhost:1'] })
      .attach();
    assert.equal(stereotypes.of(broker)?.kind, 'broker');
    assert.equal(stereotypes.of(broker)?.sub, 'nats');
  });
});

describe('call fields', () => {
  test('[broker-t229] natsCall holds the stream and the sequence of an event', async () => {
    await asl.$test({ kind: 'event' }, () => {
      natsCall.setAll({ stream: 'orders_order-created', sequence: 7 });
      testMatch.same([natsCall.stream, natsCall.sequence], ['orders_order-created', 7]);
      return Promise.resolve();
    });
  });

  test('[broker-t230] natsCall is only for event contexts', async () => {
    await asl.$test({ kind: 'http' }, () => {
      assert.throws(() => {
        natsCall.setAll({ stream: 's', sequence: 1 });
      }, DeveloperError);
      return Promise.resolve();
    });
  });
});

describe('config', () => {
  test('[broker-t231] the main broker reads BROKER_NATS_*, another name its own keys', () => {
    const main = BrokerNats.create().configure(BROKER_NATS_CONFIG).attach();
    const events = BrokerNats.create('events').configure(BROKER_NATS_CONFIG).attach();
    config.load({
      sources: [
        testTool.source(
          {
            BROKER_NATS_SERVERS: 'localhost:1;127.0.0.1:2',
            BROKER_NATS_EVENTS_SERVERS: 'localhost:3',
            BROKER_NATS_EVENTS_ACK_WAIT_MS: '5000',
          },
          'env',
        ),
      ],
    });
    testMatch.same(main.$leyyo.options().servers, ['localhost:1', '127.0.0.1:2']);
    testMatch.like(events.$leyyo.options(), { servers: ['localhost:3'], ackWaitMs: 5000 });
  });

  test('[broker-t232] an empty list of servers is a developer error', async () => {
    const broker = BrokerNats.create('empty').configure({ servers: [] }).attach();
    await assert.rejects(
      broker.connect(),
      testMatch.error({
        code: 'leyyo.broker.nats.missing-servers',
      }),
    );
  });
});

describe('sealed fields', () => {
  test('[broker-t233] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerNatsConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, ['eventLedger', 'insecure', 'password', 'servers', 'token', 'user']);
  });
});

describe('progress signals', () => {
  test('[broker-t234] a progress signal on a closed connection stops the signals instead of escaping the timer', async () => {
    vi.useFakeTimers();
    try {
      const broker = BrokerNats.create('closing')
        .configure({ servers: ['localhost:1'] })
        .attach();
      let signals = 0;
      // Stands in for a JsMsg whose connection closed while the handler runs.
      const message = {
        headers: undefined,
        seq: 1,
        info: { stream: 'orders', streamSequence: 1 },
        data: Buffer.from('{}'),
        working: () => {
          signals++;
          throw new ClosedConnectionError();
        },
        ack: () => undefined,
        nak: () => undefined,
      };
      let release = (): void => undefined;
      const handled = new Promise<void>((r) => {
        release = r;
      });
      const handleOne = (
        broker as unknown as {
          _handleOne(
            topic: string,
            message: unknown,
            options: { group: string; onMessage: () => Promise<void> },
            ackWaitMs: number,
          ): Promise<void>;
        }
      )._handleOne.bind(broker);
      const done = handleOne('orders', message, { group: 'g', onMessage: () => handled }, 2000);
      await vi.advanceTimersByTimeAsync(5000);
      release();
      await done;
      assert.equal(signals, 1);
    } finally {
      vi.useRealTimers();
    }
  });

  test('[broker-t235] a progress signal that cannot go loses the lease: the handler is told (fencing)', async () => {
    vi.useFakeTimers();
    try {
      const broker = BrokerNats.create('fenced')
        .configure({ servers: ['localhost:1'] })
        .attach();
      const message = {
        headers: undefined,
        seq: 1,
        info: { stream: 'orders', streamSequence: 1 },
        data: Buffer.from('{}'),
        working: () => {
          throw new ClosedConnectionError();
        },
        ack: () => undefined,
        nak: () => undefined,
      };
      const reasons: unknown[] = [];
      const handleOne = (
        broker as unknown as {
          _handleOne(
            topic: string,
            message: unknown,
            options: {
              group: string;
              onMessage: (topic: string, wire: { leaseLost?: AbortSignal }) => Promise<void>;
            },
            ackWaitMs: number,
          ): Promise<void>;
        }
      )._handleOne.bind(broker);
      const done = handleOne(
        'orders',
        message,
        {
          group: 'g',
          onMessage: (_topic, wire) =>
            new Promise<void>((_resolve, reject) => {
              wire.leaseLost?.addEventListener('abort', () => {
                reasons.push(wire.leaseLost?.reason as unknown);
                reject(wire.leaseLost?.reason as Error);
              });
            }),
        },
        2000,
      );
      await vi.advanceTimersByTimeAsync(1500);
      await done;
      assert.equal(reasons.length, 1);
      assert.ok(reasons[0] instanceof BrokerUnavailableError);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe('stream limits', () => {
  /** A broker whose JetStream manager is a fake that records the streams added and updated. */
  function fakeStreams(options: Record<string, unknown> = {}): {
    readonly broker: BrokerNats;
    readonly added: Record<string, unknown>[];
    readonly updated: [string, Record<string, unknown>][];
    readonly existing: Set<string>;
  } {
    const broker = BrokerNats.create(`limits${String(Math.random()).slice(2, 8)}`)
      .configure({ servers: ['localhost:1'], ...options })
      .attach();
    const added: Record<string, unknown>[] = [];
    const updated: [string, Record<string, unknown>][] = [];
    const existing = new Set<string>();
    (broker as unknown as { _connected: unknown })._connected = {
      jsm: {
        streams: {
          add: (settings: Record<string, unknown>) => {
            added.push(settings);
            return existing.has(settings['name'] as string)
              ? Promise.reject(
                  new Error('stream name already in use with a different configuration'),
                )
              : Promise.resolve({});
          },
          update: (name: string, settings: Record<string, unknown>) => {
            updated.push([name, settings]);
            return Promise.resolve({});
          },
        },
      },
    };
    return { broker, added, updated, existing };
  }

  /** Calls the protected `createTopics` of the broker. */
  function create(broker: BrokerNats, topics: string[]): Promise<void> {
    return (
      broker as unknown as { createTopics(t: readonly string[]): Promise<void> }
    ).createTopics(topics);
  }

  const DAY_NS = 24 * 3600 * 1e9;

  test('[broker-t236] the streams of the application keep 7 days, their dead letters 14, by default', async () => {
    const { broker, added, updated } = fakeStreams();
    await create(broker, ['orders.order-placed', 'orders.order-placed.dlq']);
    testMatch.same(
      added.map((s) => [s['name'], s['max_age'], s['max_bytes']]),
      [
        ['orders_order-placed', 7 * DAY_NS, undefined],
        ['orders_order-placed_dlq', 14 * DAY_NS, undefined],
      ],
    );
    testMatch.same(updated, []);
  });

  test('[broker-t237] streamMaxAgeMs, dlqMaxAgeMs and streamMaxBytes are set, also on a stream made before', async () => {
    const { broker, updated, existing } = fakeStreams({
      streamMaxAgeMs: 3600_000,
      dlqMaxAgeMs: 2 * 3600_000,
      streamMaxBytes: 1_073_741_824,
    });
    existing.add('orders_order-placed');
    existing.add('orders_order-placed_dlq');
    await create(broker, ['orders.order-placed', 'orders.order-placed.dlq', 'leyyo.sql.opened']);
    testMatch.same(updated, [
      ['orders_order-placed', { max_age: 3600 * 1e9, max_bytes: 1_073_741_824 }],
      ['orders_order-placed_dlq', { max_age: 2 * 3600 * 1e9, max_bytes: 1_073_741_824 }],
    ]);
  });

  test('[broker-t238] stream limits out of their range are developer errors', async () => {
    for (const options of [{ streamMaxAgeMs: 0 }, { dlqMaxAgeMs: 1.5 }, { streamMaxBytes: 1024 }]) {
      const { broker } = fakeStreams(options);
      await assert.rejects(
        create(broker, ['orders.order-placed']),
        testMatch.error({
          code: 'leyyo.broker.nats.invalid-stream-limits',
        }),
      );
    }
  });
});

describe('consumers', () => {
  /** A broker with no server, for the protected and private parts of a consumer. */
  function offline(name: string, options: Record<string, unknown> = {}): BrokerNats {
    return BrokerNats.create(name)
      .configure({ servers: ['localhost:1'], ...options })
      .attach();
  }

  test('[broker-t239] a consumer whose stream of one topic cannot start stops the loops it started for the others', async () => {
    const broker = offline('several');
    const stopped: string[] = [];
    const inner = broker as unknown as {
      _consumeStream(topic: string): Promise<{ stop(): Promise<void> }>;
      consume(options: object): Promise<unknown>;
    };
    inner._consumeStream = (topic: string) =>
      topic === 'orders.order-paid'
        ? Promise.reject(new Error('no permission for the consumer'))
        : Promise.resolve({
            stop: () => {
              stopped.push(topic);
              return Promise.resolve();
            },
          });
    await assert.rejects(
      inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-placed', 'orders.order-paid', 'orders.order-sent'],
      }),
      /no permission/,
    );
    testMatch.same(stopped.sort(), ['orders.order-placed', 'orders.order-sent']);
  });

  test('[broker-t240] messages are pulled one at a time and handled up to concurrency at once; one waiting for a slot sends progress signals', async () => {
    vi.useFakeTimers();
    const broker = offline('parallel', { concurrency: 2, ackWaitMs: 2000 });
    const pulls: unknown[] = [];
    const queue: unknown[] = [];
    let wake: () => void = () => undefined;
    let isClosed = false;
    const messages = {
      close: () => {
        isClosed = true;
        wake();
        return Promise.resolve();
      },
      async *[Symbol.asyncIterator]() {
        for (;;) {
          while (queue.length === 0 && !isClosed) {
            await new Promise<void>((r) => {
              wake = r;
            });
          }
          if (isClosed) {
            return;
          }
          yield queue.shift();
        }
      },
    };
    (broker as unknown as { _connected: unknown })._connected = {
      jsm: { consumers: { add: () => Promise.resolve({ name: 'billing_invoices' }) } },
      js: {
        consumers: {
          get: () =>
            Promise.resolve({
              consume: (options: unknown) => {
                pulls.push(options);
                return Promise.resolve(messages);
              },
            }),
        },
      },
    };
    const signals = [0, 0, 0];
    const acks: number[] = [];
    const message = (index: number): object => ({
      headers: undefined,
      seq: index,
      info: { stream: 'orders_order-placed', streamSequence: index },
      data: Buffer.from('{}'),
      working: () => {
        signals[index] = (signals[index] ?? 0) + 1;
      },
      ack: () => {
        acks.push(index);
      },
      nak: () => undefined,
    });
    const releases: (() => void)[] = [];
    let running = 0;
    let most = 0;
    try {
      const run = await (
        broker as unknown as {
          _startStream(
            topic: string,
            options: object,
          ): Promise<{ messages: Promise<{ close(): Promise<void> }>; done: Promise<void> }>;
        }
      )._startStream('orders.order-placed', {
        group: 'billing.invoices',
        topics: ['orders.order-placed'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: () => {
          running++;
          most = Math.max(most, running);
          return new Promise<void>((r) => {
            releases.push(() => {
              running--;
              r();
            });
          });
        },
      });
      testMatch.same(pulls, [{ max_messages: 1, abort_on_missing_resource: true }]);
      queue.push(message(0), message(1), message(2));
      wake();
      await vi.advanceTimersByTimeAsync(0);
      // Two run, the third waits for a slot and keeps its place with progress signals.
      assert.equal(running, 2);
      await vi.advanceTimersByTimeAsync(2500);
      assert.ok((signals[2] ?? 0) >= 2);
      releases.shift()?.();
      await vi.advanceTimersByTimeAsync(0);
      assert.equal(running, 2);
      releases.shift()?.();
      releases.shift()?.();
      await vi.advanceTimersByTimeAsync(0);
      await (await run.messages).close();
      await run.done;
      assert.equal(most, 2);
      testMatch.same(acks.sort(), [0, 1, 2]);
    } finally {
      vi.useRealTimers();
    }
  });

  test('[broker-t289] a stop gives back the message waiting for a slot unhandled (NAK); the one in hand finishes', async () => {
    const broker = offline('stop-waiting', { concurrency: 1 });
    const queue: unknown[] = [];
    let wake: () => void = () => undefined;
    let isClosed = false;
    const messages = {
      close: () => {
        isClosed = true;
        wake();
        return Promise.resolve();
      },
      async *[Symbol.asyncIterator]() {
        for (;;) {
          while (queue.length === 0 && !isClosed) {
            await new Promise<void>((r) => {
              wake = r;
            });
          }
          if (isClosed) {
            return;
          }
          yield queue.shift();
        }
      },
    };
    (broker as unknown as { _connected: unknown })._connected = {
      jsm: { consumers: { add: () => Promise.resolve({ name: 'billing_invoices' }) } },
      js: {
        consumers: {
          get: () => Promise.resolve({ consume: () => Promise.resolve(messages) }),
        },
      },
    };
    const acks: number[] = [];
    const naks: number[] = [];
    const message = (index: number): object => ({
      headers: undefined,
      seq: index,
      info: { stream: 'orders_order-placed', streamSequence: index },
      data: Buffer.from('{}'),
      working: () => undefined,
      ack: () => {
        acks.push(index);
      },
      nak: () => {
        naks.push(index);
      },
    });
    let handled = 0;
    let finish: () => void = () => undefined;
    const options = {
      group: 'billing.invoices',
      topics: ['orders.order-placed'],
      fromBeginning: false,
      isBroadcast: false,
      onMessage: () => {
        handled++;
        return new Promise<void>((r) => {
          finish = r;
        });
      },
    };
    const inner = broker as unknown as {
      _startStream(topic: string, options: object): Promise<unknown>;
      _stopRun(run: unknown, options: object): Promise<void>;
    };
    const run = await inner._startStream('orders.order-placed', options);
    queue.push(message(0), message(1));
    wake();
    await vi.waitFor(() => {
      assert.equal(handled, 1);
    });
    // The second message waits for the slot of the first while the run stops.
    await testTool.settle(10);
    const stopping = inner._stopRun(run, options);
    finish();
    await stopping;
    assert.equal(handled, 1);
    testMatch.same(acks, [0]);
    testMatch.same(naks, [1]);
  });

  test('[broker-t241] a timeout, a message too large or a full stream fails the call only, not the connection', () => {
    const broker = offline('limits');
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    const late = map(new TimeoutError());
    assert.ok(late instanceof BrokerTimeoutError);
    assert.ok(
      map(InvalidArgumentError.format('payload', 'max_payload size exceeded')) instanceof
        BrokerMessageTooLargeError,
    );
    const apiError = (err_code: number, description: string): Error =>
      new JetStreamApiError({ code: 400, err_code, description });
    assert.ok(
      map(apiError(10054, 'message size exceeds maximum allowed')) instanceof
        BrokerMessageTooLargeError,
    );
    const full = map(apiError(10077, 'maximum messages exceeded'));
    assert.ok(full instanceof BrokerQuotaError);
    assert.equal(full.params['$status'], 429);
    assert.ok(map(apiError(10047, 'insufficient storage resources')) instanceof BrokerQuotaError);
    assert.ok(map(new ClosedConnectionError()) instanceof BrokerUnavailableError);
    assert.ok(!(late instanceof BrokerUnavailableError));
  });
});

describe('the health check and refused grants', () => {
  test('[broker-t242] the health check sends a PING and waits for the PONG; refused credentials or subjects are BrokerAuthenticationError', async () => {
    const broker = BrokerNats.create('pinged')
      .configure({ servers: ['localhost:1'] })
      .attach();
    const inner = broker as unknown as { _connected: unknown };
    let asked = 0;
    inner._connected = {
      client: {
        flush: () => {
          asked++;
          return Promise.resolve();
        },
      },
    };
    try {
      await broker.ping();
      assert.equal(asked, 1);
    } finally {
      inner._connected = undefined;
    }
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    for (const name of ['AuthorizationError', 'PermissionViolationError']) {
      assert.ok(
        map(Object.assign(new Error('refused'), { name })) instanceof BrokerAuthenticationError,
        name,
      );
    }
  });
});

describe('a consumer whose loop ends', () => {
  test('[broker-t243] a restart that fails is logged, never an unhandled rejection, and the stop ends', async () => {
    const broker = BrokerNats.create('restarting')
      .configure({ servers: ['localhost:1'] })
      .attach();
    const inner = broker as unknown as {
      _startStream(): Promise<unknown>;
      _restartStream(): Promise<unknown>;
      _consumeStream(topic: string, options: object): Promise<{ stop(): Promise<void> }>;
    };
    // A run whose loop ended at once (its connection went), and a restart that fails.
    inner._startStream = () =>
      Promise.resolve({
        messages: Promise.resolve({ close: () => Promise.resolve() }),
        done: Promise.resolve(),
        stream: 'orders_order-placed',
        name: 'billing_invoices',
        stopping: new AbortController(),
      });
    inner._restartStream = () => Promise.reject(new Error('the run could not close'));
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown): void => void unhandled.push(e);
    process.on('unhandledRejection', onUnhandled);
    const lines = logger.$testCapture();
    try {
      const loop = await inner._consumeStream('orders.order-placed', {
        group: 'billing.invoices',
        isBroadcast: false,
      });
      await testTool.settle(20);
      await loop.stop();
      testMatch.same(unhandled, []);
      assert.equal(
        lines.some((l) => l.message === 'a consumer could not start again'),
        true,
      );
    } finally {
      process.off('unhandledRejection', onUnhandled);
      logger.$testReset();
    }
  });

  test('[broker-t244] a consumer removed on the server ends the loop, which starts again and creates the consumer again', async () => {
    vi.useFakeTimers();
    const broker = BrokerNats.create('removed')
      .configure({ servers: ['localhost:1'] })
      .attach();
    const pulls: { abort_on_missing_resource?: boolean }[] = [];
    let adds = 0;
    const closers: (() => void)[] = [];
    /** Messages of a consumer: none; a removed consumer ends them only when asked to abort. */
    const messagesOf = (options: { abort_on_missing_resource?: boolean }, isRemoved: boolean) => {
      let close: () => void = () => undefined;
      const closed = new Promise<void>((r) => {
        close = r;
      });
      closers.push(close);
      return {
        close: () => {
          close();
          return Promise.resolve();
        },
        async *[Symbol.asyncIterator]() {
          if (isRemoved && options.abort_on_missing_resource === true) {
            throw new Error('consumer not found');
          }
          await closed;
          yield* [];
        },
      };
    };
    const inner = broker as unknown as {
      _connected: unknown;
      _consumeStream(topic: string, options: object): Promise<{ stop(): Promise<void> }>;
    };
    inner._connected = {
      jsm: {
        consumers: {
          add: () => {
            adds++;
            return Promise.resolve({ name: 'billing_invoices' });
          },
        },
      },
      js: {
        consumers: {
          get: () =>
            Promise.resolve({
              consume: (options: { abort_on_missing_resource?: boolean }) => {
                pulls.push(options);
                return Promise.resolve(messagesOf(options, pulls.length === 1));
              },
            }),
        },
      },
    };
    const lines = logger.$testCapture();
    try {
      const loop = await inner._consumeStream('orders.order-placed', {
        group: 'billing.invoices',
        topics: ['orders.order-placed'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: () => Promise.resolve(),
      });
      await vi.advanceTimersByTimeAsync(5_000);
      assert.equal(pulls[0]?.abort_on_missing_resource, true);
      assert.equal(adds, 2);
      assert.equal(
        lines.some((l) => l.message === 'a consumer stopped'),
        true,
      );
      const stopping = loop.stop();
      await vi.advanceTimersByTimeAsync(0);
      await stopping;
    } finally {
      closers.forEach((c) => {
        c();
      });
      inner._connected = undefined;
      logger.$testReset();
      vi.useRealTimers();
    }
  });
});
