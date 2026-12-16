import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  BaseError,
  ConflictError,
  DeveloperError,
  ErrorDef,
  findByFqn,
  HandlerTimeoutError,
  logger,
  defineNamespace,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerSetup,
  brokerHookReplier,
  brokerHookTransport,
  brokers,
  type BrokerMessage,
  type BrokerSettings,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
  BrokerUnavailableError,
} from '@leyyo/broker';
import { BrokerMemory, type BrokerMemoryOptions } from '@leyyo/broker/testing';
import { RefusingBroker } from './fixtures/support.ts';

/** The FQN prefix of the errors of this test file. */
const FQN = defineNamespace('leyyo.broker.test');

/** A memory broker whose consumers start only when the test lets them, and that counts them. */
class GatedMemory extends BrokerMemory {
  static createGated(name: string): BrokerSetup<GatedMemory, BrokerMemoryOptions> {
    return new BrokerSetup<GatedMemory, BrokerMemoryOptions>(
      name,
      (settings, n) => new GatedMemory(n, settings),
      undefined,
    );
  }

  /** Consumers started and not stopped. */
  running = 0;
  /** The options of every consumer started. */
  readonly started: WireConsumerOptions[] = [];
  private _gate: Promise<void> = Promise.resolve();
  private _open: () => void = () => undefined;

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerMemoryOptions, BrokerMemoryOptions>,
  ) {
    super(name, settings);
  }

  /** The next consumers wait until `release`. */
  hold(): void {
    this._gate = new Promise((resolve) => {
      this._open = resolve;
    });
  }

  /**
   * How long a new consumer of a `.reply` topic misses what is published, as a new Kafka group
   * fixes where it starts some time after it joined.
   */
  replyBlindMs = 0;

  /** Lets the waiting consumers start. */
  release(): void {
    this._open();
    this._gate = Promise.resolve();
  }

  /** Sends wire messages as they are, without the checks of `publish`. */
  sendRaw(topic: string, messages: readonly WireMessage[]): Promise<void> {
    return this.send(topic, messages);
  }

  protected override async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    await this._gate;
    this.started.push(options);
    const blindUntil = options.topics.some((t) => t.endsWith('.reply'))
      ? Date.now() + this.replyBlindMs
      : 0;
    const consumer = await super.consume({
      ...options,
      onMessage: (topic, message) =>
        Date.now() < blindUntil ? Promise.resolve() : options.onMessage(topic, message),
    });
    this.running++;
    return {
      stop: async () => {
        this.running--;
        await consumer.stop();
      },
    };
  }
}

afterEach(() => {
  brokers.$testReset();
});

describe('pause, resume and close while a consumer starts', () => {
  test('[broker-t436] a plain close waits for a consumer stop past callTimeoutMs, then disconnects', async () => {
    const broker = GatedMemory.createGated('stuck-stop').configure({ callTimeoutMs: 25 }).attach();
    await broker.connect();
    const release = Promise.withResolvers<undefined>();
    const stopStarted = Promise.withResolvers<undefined>();
    const driver = broker as unknown as {
      consume(options: WireConsumerOptions): Promise<WireConsumer>;
    };
    const consume = vi.spyOn(driver, 'consume').mockResolvedValue({
      stop: () => {
        stopStarted.resolve(undefined);
        return release.promise;
      },
    });
    onTestFinished(() => {
      release.resolve(undefined);
      consume.mockRestore();
      vi.useRealTimers();
    });
    await broker.subscribe({
      topics: 'orders.order-raced',
      purpose: 'billing',
      handler: () => Promise.resolve(),
    });
    // Fake timers from here on: a cap of the close (callTimeoutMs) would fire on the advance.
    vi.useFakeTimers();
    let isClosed = false;
    const closing = broker.close().then(() => {
      isClosed = true;
    });
    await stopStarted.promise;
    await vi.advanceTimersByTimeAsync(1_000);
    assert.equal(isClosed, false);
    assert.equal(broker.isConnected, true);
    vi.useRealTimers();
    release.resolve(undefined);
    await closing;
    assert.equal(broker.isConnected, false);
  });

  test('[broker-t447] a close with a budget leaves a stuck consumer stop behind and disconnects', async () => {
    const broker = GatedMemory.createGated('stuck-stop-budget')
      .configure({ callTimeoutMs: 0 })
      .attach();
    await broker.connect();
    const release = Promise.withResolvers<undefined>();
    let stopStarted = false;
    const driver = broker as unknown as {
      consume(options: WireConsumerOptions): Promise<WireConsumer>;
    };
    const consume = vi.spyOn(driver, 'consume').mockResolvedValue({
      stop: () => {
        stopStarted = true;
        return release.promise;
      },
    });
    onTestFinished(() => {
      release.resolve(undefined);
      consume.mockRestore();
    });
    const lines = logger.$testCapture();
    onTestFinished(() => {
      logger.$testReset();
    });
    await broker.subscribe({
      topics: 'orders.order-raced',
      purpose: 'billing',
      handler: () => Promise.resolve(),
    });
    await broker.close(60);
    assert.equal(stopStarted, true);
    assert.equal(broker.isConnected, false);
    assert.equal(
      lines.filter(
        (l) =>
          l.message === 'broker cleanup outlasted the close budget' &&
          l.fields?.['phase'] === 'consumers',
      ).length,
      1,
    );
  });

  test('[broker-t437] the explicit close budget also bounds driver disconnect', async () => {
    const broker = GatedMemory.createGated('stuck-disconnect')
      .configure({ callTimeoutMs: 0 })
      .attach();
    await broker.connect();
    const release = Promise.withResolvers<undefined>();
    const driver = broker as unknown as { disconnect(): Promise<void> };
    const disconnect = vi.spyOn(driver, 'disconnect').mockReturnValueOnce(release.promise);
    onTestFinished(async () => {
      release.resolve(undefined);
      disconnect.mockRestore();
      await broker.close();
    });
    const lines = logger.$testCapture();
    onTestFinished(() => {
      logger.$testReset();
    });
    await broker.close(30);
    assert.equal(disconnect.mock.calls.length, 1);
    // callTimeoutMs 0 sets no limit: the budget cut the close, and the warning says so.
    assert.equal(
      lines.filter((l) => l.message === 'broker cleanup outlasted the close budget').length,
      1,
    );
  });

  test("[broker-t448] with callTimeoutMs 0 a plain close waits for the driver's close, however long", async () => {
    const broker = GatedMemory.createGated('slow-disconnect')
      .configure({ callTimeoutMs: 0 })
      .attach();
    await broker.connect();
    const release = Promise.withResolvers<undefined>();
    const driver = broker as unknown as { disconnect(): Promise<void> };
    const disconnect = vi.spyOn(driver, 'disconnect').mockReturnValueOnce(release.promise);
    onTestFinished(() => {
      release.resolve(undefined);
      disconnect.mockRestore();
      vi.useRealTimers();
    });
    vi.useFakeTimers();
    let isClosed = false;
    const closing = broker.close().then(() => {
      isClosed = true;
    });
    // Past the default call limit (120 s): 0 means no limit, not the default.
    await vi.advanceTimersByTimeAsync(130_000);
    assert.equal(disconnect.mock.calls.length, 1);
    assert.equal(isClosed, false);
    vi.useRealTimers();
    release.resolve(undefined);
    await closing;
  });

  test('[broker-t95] a pause while a resume starts the consumer leaves the reader stopped', async () => {
    const broker = GatedMemory.createGated('race-pause').configure({}).attach();
    await broker.connect();
    const got: number[] = [];
    await broker.subscribe({
      topics: 'orders.order-raced',
      purpose: 'billing',
      handler: (m) => {
        got.push(m.data as number);
        return Promise.resolve();
      },
    });
    await broker.$leyyo.pauseReaders({ target: 'orders.order-raced' });
    broker.hold();
    const resumed = broker.$leyyo.resumeReaders({ target: 'orders.order-raced' });
    await testTool.settle(10);
    const paused = broker.$leyyo.pauseReaders({ target: 'orders.order-raced' });
    broker.release();
    await Promise.all([resumed, paused]);
    await broker.publish('orders.order-raced', { data: 1 });
    await broker.drain();
    assert.equal(broker.running, 0);
    testMatch.same(got, []);
    await broker.close();
  });

  test('[broker-t96] a close while subscribe starts the consumer stops it', async () => {
    const broker = GatedMemory.createGated('race-close').configure({}).attach();
    await broker.connect();
    broker.hold();
    const subscribed = broker.subscribe({
      topics: 'orders.order-raced',
      purpose: 'billing',
      handler: () => Promise.resolve(),
    });
    await testTool.settle(10);
    const closed = broker.close();
    broker.release();
    await Promise.allSettled([subscribed, closed]);
    assert.equal(broker.running, 0);
  });

  test('[broker-t97] a resume that cannot start keeps the reader paused, and a later resume starts it', async () => {
    const broker = GatedMemory.createGated('race-fail').configure({}).attach();
    await broker.connect();
    await broker.subscribe({
      topics: 'orders.order-raced',
      purpose: 'billing',
      handler: () => Promise.resolve(),
    });
    await broker.$leyyo.pauseReaders({ target: 'orders.order-raced' });
    // The consumer cannot start: creating its topics fails once.
    let isBroken = true;
    const create = (
      broker as unknown as { createTopics: (t: readonly string[]) => Promise<void> }
    ).createTopics.bind(broker);
    (broker as unknown as { createTopics: (t: readonly string[]) => Promise<void> }).createTopics =
      (topics) => {
        if (isBroken) {
          isBroken = false;
          return Promise.reject(new Error('down'));
        }
        return create(topics);
      };
    // Topics known already are not created again; forget them so the start creates them.
    (broker as unknown as { _brokerTopics: Set<string> })._brokerTopics.clear();
    await broker.$leyyo.resumeReaders({ target: 'orders.order-raced' });
    assert.equal(broker.running, 0);
    await broker.$leyyo.resumeReaders({ target: 'orders.order-raced' });
    assert.equal(broker.running, 1);
    await broker.close();
  });

  test('[broker-t98] a resume that cannot start is tried again in the background until the reader runs', async () => {
    const broker = GatedMemory.createGated('race-retry').configure({}).attach();
    await broker.connect();
    await broker.subscribe({
      topics: 'orders.order-raced',
      purpose: 'billing',
      handler: () => Promise.resolve(),
    });
    await broker.$leyyo.pauseReaders({ target: 'orders.order-raced' });
    // The consumer cannot start twice: the resume and the first try in the background fail.
    let failures = 2;
    const inner = broker as unknown as {
      createTopics: (t: readonly string[]) => Promise<void>;
      _brokerTopics: Set<string>;
    };
    const create = inner.createTopics.bind(broker);
    inner.createTopics = (topics) => {
      if (failures > 0) {
        failures--;
        return Promise.reject(new BrokerUnavailableError({ connection: 'race-retry', op: 'x' }));
      }
      return create(topics);
    };
    inner._brokerTopics.clear();
    const lines = logger.$testCapture();
    vi.useFakeTimers();
    try {
      await broker.$leyyo.resumeReaders({ target: 'orders.order-raced' });
      assert.equal(broker.running, 0);
      // No other resume comes: the waits of the tries (about 1 s, then 2 s) start it.
      await vi.advanceTimersByTimeAsync(5_000);
      assert.equal(broker.running, 1);
      assert.equal(failures, 0);
      assert.equal(
        lines.filter((l) => l.message === 'a paused reader could not start again; trying later')
          .length,
        2,
      );
    } finally {
      vi.useRealTimers();
      logger.$testReset();
    }
    await broker.close();
    assert.equal(broker.running, 0);
  });
});

describe('handler timeout, limits and data versions', () => {
  test('[broker-t99] a handler that takes longer than handlerTimeoutMs fails and goes to the dead letters', async () => {
    const broker = BrokerMemory.create('slow')
      .configure({ retries: 0, handlerTimeoutMs: 30 })
      .attach();
    await broker.connect();
    await broker.subscribe({
      topics: 'orders.order-slow',
      purpose: 'billing',
      // It honours its signal, so it ends within the grace and the timeout is its failure.
      handler: (m) =>
        new Promise<void>((_resolve, reject) => {
          m.signal.addEventListener('abort', () => {
            reject(m.signal.reason as Error);
          });
        }),
    });
    await broker.publish('orders.order-slow', { data: 1 });
    await broker.drain();
    const dead = broker.native.get('orders.order-slow.dlq') ?? [];
    assert.equal(dead.length, 1);
    assert.equal(dead[0]?.headers['dlq-error'], 'leyyo.core.HandlerTimeoutError');
    await broker.close();
  });

  test('[broker-t100] retries, waits and the timeout out of their limits are refused', async () => {
    for (const options of [
      { retries: 101 },
      { retryDelayMs: 300_001 },
      { retryMaxDelayMs: 3_600_000 },
      { handlerTimeoutMs: 0 },
    ]) {
      assert.throws(
        () => BrokerMemory.create('limits').configure(options).attach(),
        DeveloperError,
      );
      brokers.$testReset();
    }
    const broker = BrokerMemory.create('limits').configure({}).attach();
    await broker.connect();
    await assert.rejects(
      broker.subscribe({
        topics: 'orders.order-limited',
        purpose: 'billing',
        retries: 1000,
        handler: () => Promise.resolve(),
      }),
      DeveloperError,
    );
    await broker.close();
  });

  test('[broker-t101] a stop ends the wait between two tries; the message is not dead-lettered', async () => {
    const broker = GatedMemory.createGated('stopping').configure({}).attach();
    await broker.connect();
    let tries = 0;
    const subscription = await broker.subscribe({
      topics: 'orders.order-stopped',
      purpose: 'billing',
      retries: 3,
      retryDelayMs: 60_000,
      handler: () => {
        tries++;
        return Promise.reject(new Error('down'));
      },
    });
    await broker.publish('orders.order-stopped', { data: 1 });
    await testTool.settle(10);
    const startedAt = performance.now();
    await subscription.stop();
    assert.ok(performance.now() - startedAt < 1000);
    assert.equal(tries, 1);
    testMatch.same(broker.native.get('orders.order-stopped.dlq'), []);
    await broker.close();
  });

  test('[broker-t102] a message with an invalid data-version goes to the dead letters untried; a missing one is 1', async () => {
    const broker = GatedMemory.createGated('versions').configure({ retries: 0 }).attach();
    await broker.connect();
    const got: BrokerMessage[] = [];
    await broker.subscribe({
      topics: 'orders.order-versioned',
      purpose: 'billing',
      handler: (m) => {
        got.push(m);
        return Promise.resolve();
      },
    });
    await broker.sendRaw(
      'orders.order-versioned',
      ['NaN', '0', '-1', '1.5', '', '2'].map((v) => ({
        value: JSON.stringify(v),
        headers: { 'data-version': v },
      })),
    );
    await broker.sendRaw('orders.order-versioned', [{ value: '"none"', headers: {} }]);
    await broker.drain();
    testMatch.same(
      got.map((m) => [m.data, m.dataVersion]),
      [
        ['2', 2],
        ['none', 1],
      ],
    );
    const dead = broker.native.get('orders.order-versioned.dlq') ?? [];
    testMatch.same(
      dead.map((d) => [
        d.headers['data-version'],
        d.headers['dlq-error'],
        d.headers['dlq-attempts'],
      ]),
      ['NaN', '0', '-1', '1.5', ''].map((v) => [
        v,
        'leyyo.broker.BrokerDataVersionInvalidError',
        '0',
      ]),
    );
    await assert.rejects(
      broker.publish('orders.order-versioned', { data: 1, dataVersion: 0 }),
      DeveloperError,
    );
    await broker.close();
  });
});

describe('hook requests', () => {
  test('[broker-t103] the answers of a new transport are read from the newest, never the past ones', async () => {
    const broker = GatedMemory.createGated('replies').configure({}).attach();
    await broker.connect();
    const stop = await brokerHookReplier(broker).answer('test.ping', (data) =>
      Promise.resolve(data),
    );
    // Answers of earlier requests, of pods long gone.
    await broker.$leyyo.publish('leyyo.test.ping.reply', {
      data: { old: true },
      headers: { 'request-id': 'gone' },
    });
    const transport = brokerHookTransport(broker, { instance: 'pod-1' });
    testMatch.same(await transport.request('test.ping', { n: 1 }), { n: 1 });
    const replies = broker.started.find((o) => o.topics.includes('leyyo.test.ping.reply'));
    assert.equal(replies?.fromBeginning, false);
    await stop();
    await broker.close();
  });

  test('[broker-t104] a request waits until its answers are read, also when a new group starts late', async () => {
    const broker = GatedMemory.createGated('late-replies').configure({}).attach();
    broker.replyBlindMs = 300;
    await broker.connect();
    const stop = await brokerHookReplier(broker).answer('test.late', (data) =>
      Promise.resolve(data),
    );
    const transport = brokerHookTransport(broker, { instance: 'pod-2', timeoutMs: 3000 });
    testMatch.same(await transport.request('test.late', { n: 2 }), { n: 2 });
    await stop();
    await broker.close();
  });
});

describe('timed-out handlers', () => {
  afterEach(() => {
    vi.useRealTimers();
    logger.$testReset();
  });

  test('[broker-t105] a handler that ignores its signal is never tried again next to itself', async () => {
    vi.useFakeTimers();
    const lines = logger.$testCapture();
    const broker = BrokerMemory.create('overrun')
      .configure({ retries: 3, retryDelayMs: 0, handlerTimeoutMs: 1000, handlerGraceMs: 500 })
      .attach();
    await broker.connect();
    let running = 0;
    let most = 0;
    let tries = 0;
    const signals: AbortSignal[] = [];
    let finish: () => void = () => undefined;
    await broker.subscribe({
      topics: 'orders.order-stuck',
      purpose: 'billing',
      handler: (m) => {
        tries++;
        running++;
        most = Math.max(most, running);
        signals.push(m.signal);
        return new Promise<void>((resolve) => {
          finish = () => {
            running--;
            resolve();
          };
        });
      },
    });
    await broker.publish('orders.order-stuck', { data: 1 });
    await vi.advanceTimersByTimeAsync(10_000);
    assert.equal(tries, 1);
    assert.equal(most, 1);
    assert.equal(signals[0]?.aborted, true);
    assert.ok(signals[0].reason instanceof HandlerTimeoutError);
    // Not dead-lettered: it failed back to the driver, whose redelivery decides.
    testMatch.same(broker.native.get('orders.order-stuck.dlq'), []);
    assert.equal(
      lines.some((l) => l.message.startsWith('a timed-out handler did not end within its grace')),
      true,
    );
    finish();
    await broker.close();
  });

  test('[broker-t106] a handler that honours its signal ends within the grace and is tried again', async () => {
    vi.useFakeTimers();
    const broker = BrokerMemory.create('honoured')
      .configure({ retries: 1, retryDelayMs: 0, handlerTimeoutMs: 1000 })
      .attach();
    await broker.connect();
    let running = 0;
    let most = 0;
    let tries = 0;
    await broker.subscribe({
      topics: 'orders.order-honoured',
      purpose: 'billing',
      handler: (m) => {
        tries++;
        running++;
        most = Math.max(most, running);
        return new Promise<void>((_resolve, reject) => {
          m.signal.addEventListener('abort', () => {
            // Ends a little later, still within the grace (1 s by default).
            setTimeout(() => {
              running--;
              reject(m.signal.reason as Error);
            }, 200);
          });
        });
      },
    });
    await broker.publish('orders.order-honoured', { data: 1 });
    await vi.advanceTimersByTimeAsync(10_000);
    assert.equal(tries, 2);
    assert.equal(most, 1);
    const dead = broker.native.get('orders.order-honoured.dlq') ?? [];
    assert.equal(dead.length, 1);
    assert.equal(dead[0]?.headers['dlq-error'], 'leyyo.core.HandlerTimeoutError');
    await broker.close();
  });

  test('[broker-t107] a handlerGraceMs out of its limits is refused', () => {
    for (const handlerGraceMs of [-1, 600_001, 1.5]) {
      assert.throws(
        () => BrokerMemory.create('grace').configure({ handlerGraceMs }).attach(),
        DeveloperError,
      );
      brokers.$testReset();
    }
  });

  test('[broker-t108] a message whose lease the driver lost has its handler aborted and is failed back, never tried again or dead-lettered', async () => {
    const broker = RefusingBroker.refusing('leased')
      .configure({ retries: 3, retryDelayMs: 0, handlerTimeoutMs: 60_000 })
      .attach();
    await broker.connect();
    broker.lease = new AbortController();
    const lease = broker.lease;
    const reasons: unknown[] = [];
    let tries = 0;
    await broker.subscribe({
      topics: 'orders.order-leased',
      purpose: 'billing',
      handler: (m) =>
        new Promise<void>((_resolve, reject) => {
          tries++;
          m.signal.addEventListener('abort', () => {
            reasons.push(m.signal.reason as unknown);
            reject(m.signal.reason as Error);
          });
          lease.abort(new BrokerUnavailableError({ connection: 'leased', op: 'keep-hidden' }));
        }),
    });
    await broker.publish('orders.order-leased', { data: 1 });
    await testTool.settle(50);
    assert.equal(tries, 1);
    assert.equal(reasons.length, 1);
    assert.ok(reasons[0] instanceof BrokerUnavailableError);
    testMatch.same(broker.native.get('orders.order-leased.dlq') ?? [], []);
    broker.lease = undefined;
    await broker.close();
  });
});

describe('writers of many topics', () => {
  test('[broker-t109] the producer markers of topics are bounded; publishing to many topics never grows them without end', async () => {
    const broker = BrokerMemory.create('many-topics').configure({}).attach();
    await broker.connect();
    for (let index = 0; index < 1_010; index++) {
      await broker.publish(`devices.reading-${String(index)}`, { data: index });
    }
    // Read only: the marker map is private state of the base.
    const writers = (broker as unknown as { _brokerWriters: Map<string, unknown> })._brokerWriters;
    assert.ok(writers.size <= 1_000);
  });
});

describe('topics the broker keeps', () => {
  test('[broker-t110] maxTopics bounds the created topics and the producer markers; an evicted topic is created again on its next use', async () => {
    const broker = BrokerMemory.create('few-topics').configure({ maxTopics: 2 }).attach();
    await broker.connect();
    for (const topic of ['devices.reading-a', 'devices.reading-b', 'devices.reading-c']) {
      await broker.publish(topic, { data: 1 });
    }
    // Read only: the caches are private state of the base.
    const inner = broker as unknown as {
      _brokerTopics: { size: number };
      _brokerWriters: { size: number };
    };
    assert.equal(inner._brokerTopics.size, 2);
    assert.equal(inner._brokerWriters.size, 2);
    await broker.publish('devices.reading-a', { data: 2 });
    assert.equal(broker.native.get('devices.reading-a')?.length, 2);
    await broker.close();
  });

  test('[broker-t111] a maxTopics out of its range is refused', () => {
    for (const maxTopics of [0, 1_000_001, 2.5]) {
      assert.throws(
        () => BrokerMemory.create('bad-topics').configure({ maxTopics }).attach(),
        DeveloperError,
      );
      brokers.$testReset();
    }
  });
});

describe('wave 4 leftovers', () => {
  afterEach(() => {
    logger.$testReset();
  });

  test('[broker-t112] a hook reply that cannot be published is logged and dropped; the handler runs once', async () => {
    const lines = logger.$testCapture();
    const broker = BrokerMemory.create('lost-replies').configure({}).attach();
    await broker.connect();
    let runs = 0;
    const stop = await brokerHookReplier(broker).answer('test.once', () => {
      runs++;
      return Promise.resolve(runs);
    });
    const leyyo = broker.$leyyo;
    const publish = leyyo.publish.bind(leyyo);
    vi.spyOn(leyyo, 'publish').mockImplementation((topic, input) =>
      topic.endsWith('.reply') ? Promise.reject(new Error('broker down')) : publish(topic, input),
    );
    await publish('leyyo.test.once', { data: {}, headers: { 'request-id': 'r1' } });
    await broker.drain();
    assert.equal(runs, 1);
    assert.ok(lines.some((l) => l.message.startsWith('the reply of a hook request could not be')));
    await stop();
    await broker.close();
  });

  test('[broker-t113] a topic with a version segment out of place still works and is warned about once', async () => {
    const lines = logger.$testCapture();
    const broker = BrokerMemory.create('versioned').configure({}).attach();
    await broker.connect();
    // Not at the end, the first version written out, a version as the event name.
    const misplaced = ['orders.v2.order-created', 'orders.order-created.v1', 'orders.v3'];
    for (const topic of misplaced) {
      await broker.publish(topic, { data: 1 });
      await broker.publish(topic, { data: 2 });
    }
    const warned = lines.filter((l) => l.message.startsWith('a topic name carries a version'));
    testMatch.same(
      warned.map((l) => l.fields?.['topic']),
      misplaced,
    );
    for (const topic of misplaced) {
      assert.equal(broker.native.get(topic)?.length, 2);
    }
    await broker.close();
  });

  test('[broker-t472] a topic that ends with v2, v3, ... carries its version without a warning, its .dlq too', async () => {
    const lines = logger.$testCapture();
    const broker = BrokerMemory.create('next-version').configure({}).attach();
    await broker.connect();
    for (const topic of ['orders.order-created.v2', 'payments.refund-requested.v10']) {
      await broker.publish(topic, { data: 1 });
      assert.equal(broker.native.get(topic)?.length, 1);
    }
    const sub = await broker.subscribe({
      topics: 'orders.order-created.v2.dlq',
      purpose: 'dead-orders',
      handler: () => Promise.resolve(),
    });
    await sub.stop();
    testMatch.same(
      lines.filter((l) => l.message.startsWith('a topic name carries a version')),
      [],
    );
    await broker.close();
  });

  test('[broker-t114] the memory driver refuses a send to a topic it never created with a DeveloperError', async () => {
    const broker = BrokerMemory.create('unknown-topic').configure({}).attach();
    await broker.connect();
    const send = (
      broker as unknown as {
        send(topic: string, messages: readonly WireMessage[]): Promise<void>;
      }
    ).send.bind(broker);
    await assert.rejects(
      send('orders.never-made', []),
      testMatch.error({ code: 'leyyo.broker.memory.unknown-topic' }),
    );
    await broker.close();
  });
});

/** An error with an FQN, as the errors of an application are declared. */
@ErrorDef(FQN, { message: 'Order {{orderId}} is locked' })
class OrderLockedError extends ConflictError {}

describe('stopping running handlers', () => {
  /** A handler that ends only when its signal is aborted, failing with its reason. */
  const honouring = (signals: AbortSignal[]) => (m: BrokerMessage) => {
    signals.push(m.signal);
    return new Promise<void>((_resolve, reject) => {
      m.signal.addEventListener('abort', () => {
        reject(m.signal.reason as Error);
      });
    });
  };

  test('[broker-t284] a stop aborts the running try; it ends at once, is not tried again nor dead-lettered', async () => {
    const broker = BrokerMemory.create('stop-running')
      .configure({ retries: 3, retryDelayMs: 0, handlerTimeoutMs: 60_000 })
      .attach();
    await broker.connect();
    const signals: AbortSignal[] = [];
    const subscription = await broker.subscribe({
      topics: 'orders.order-running',
      purpose: 'billing',
      handler: honouring(signals),
    });
    await broker.publish('orders.order-running', { data: 1 });
    await testTool.until(() => signals.length === 1);
    const startedAt = performance.now();
    await subscription.stop();
    assert.ok(performance.now() - startedAt < 1000);
    assert.equal(signals.length, 1);
    assert.equal(signals[0]?.aborted, true);
    assert.ok(signals[0].reason instanceof BrokerUnavailableError);
    testMatch.same(broker.native.get('orders.order-running.dlq'), []);
    await broker.close();
  });

  test('[broker-t285] close() aborts the running tries of every consumer, but not the try of the handler that closes', async () => {
    const broker = BrokerMemory.create('close-running')
      .configure({ retries: 3, retryDelayMs: 0, handlerTimeoutMs: 60_000 })
      .attach();
    await broker.connect();
    // The store, read while open: `native` is not readable after the close.
    const topics = broker.native;
    const signals: AbortSignal[] = [];
    await broker.subscribe({
      topics: 'orders.order-waiting',
      purpose: 'billing',
      handler: honouring(signals),
    });
    let ownSignal: AbortSignal | undefined;
    let closing: Promise<void> | undefined;
    await broker.subscribe({
      topics: 'orders.order-closing',
      purpose: 'shipping',
      handler: async (m) => {
        ownSignal = m.signal;
        closing = broker.close();
        await closing;
      },
    });
    await broker.publish('orders.order-waiting', { data: 1 });
    await testTool.until(() => signals.length === 1);
    const startedAt = performance.now();
    await broker.publish('orders.order-closing', { data: 1 });
    await testTool.until(() => closing !== undefined);
    await closing;
    await testTool.until(() => signals[0]?.aborted === true);
    assert.ok(performance.now() - startedAt < 1000);
    assert.ok(signals[0]?.reason instanceof BrokerUnavailableError);
    assert.equal(ownSignal?.aborted, false);
    testMatch.same(topics.get('orders.order-waiting.dlq'), []);
  });

  test('[broker-t287] dlq-error holds the FQN of the error class, so it revives; the class name without one', async () => {
    const broker = BrokerMemory.create('dlq-fqn').configure({ retries: 0 }).attach();
    await broker.connect();
    await broker.subscribe({
      topics: 'orders.order-locked',
      purpose: 'billing',
      handler: () => Promise.reject(new OrderLockedError({ orderId: 7 })),
    });
    await broker.subscribe({
      topics: 'orders.order-plain',
      purpose: 'shipping',
      handler: () => Promise.reject(new Error('plain')),
    });
    await broker.publish('orders.order-locked', { data: 1 });
    await broker.publish('orders.order-plain', { data: 1 });
    await broker.drain();
    const locked = broker.native.get('orders.order-locked.dlq')?.[0]?.headers['dlq-error'];
    assert.equal(locked, 'leyyo.broker.test.OrderLockedError');
    assert.equal(findByFqn(locked), OrderLockedError);
    assert.equal(broker.native.get('orders.order-plain.dlq')?.[0]?.headers['dlq-error'], 'Error');
    await broker.close();
  });

  test('[broker-t307] dlq-error names an error class through contractNames: one without an FQN is warned about, a revived one keeps its name', async () => {
    class LooseError extends BaseError {}
    const broker = BrokerMemory.create('dlq-loose').configure({ retries: 0 }).attach();
    await broker.connect();
    await broker.subscribe({
      topics: 'orders.order-loose',
      purpose: 'billing',
      handler: () => Promise.reject(new LooseError('loose')),
    });
    await broker.subscribe({
      topics: 'orders.order-revived',
      purpose: 'shipping',
      handler: () => {
        // An error of another service, revived here under the name it came with.
        const revived = new LooseError('revived');
        revived.name = 'com.other.OrderGoneError';
        return Promise.reject(revived);
      },
    });
    const lines = logger.$testCapture();
    try {
      await broker.publish('orders.order-loose', { data: 1 });
      await broker.publish('orders.order-revived', { data: 1 });
      await broker.drain();
      testMatch.like(
        lines.filter((l) => l.error?.params?.['class'] === 'LooseError'),
        [{ error: { code: 'leyyo.core.fqn.missing' } }],
      );
    } finally {
      logger.$testReset();
    }
    const errorOf = (topic: string): string | undefined =>
      broker.native.get(`${topic}.dlq`)?.[0]?.headers['dlq-error'];
    assert.equal(errorOf('orders.order-loose'), 'LooseError');
    assert.equal(errorOf('orders.order-revived'), 'com.other.OrderGoneError');
    await broker.close();
  });
});
