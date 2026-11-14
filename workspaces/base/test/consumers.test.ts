import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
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
} from '@leyyo/broker';
import { BrokerMemory, type BrokerMemoryOptions } from '@leyyo/broker/testing';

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

describe('[14.1] pause, resume and close while a consumer starts', () => {
  it('[14.1.1] a pause while a resume starts the consumer leaves the reader stopped', async () => {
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
    expect(broker.running).toBe(0);
    expect(got).toEqual([]);
    await broker.close();
  });

  it('[14.1.2] a close while subscribe starts the consumer stops it', async () => {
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
    expect(broker.running).toBe(0);
  });

  it('[14.1.3] a resume that cannot start keeps the reader paused, and a later resume starts it', async () => {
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
    expect(broker.running).toBe(0);
    await broker.$leyyo.resumeReaders({ target: 'orders.order-raced' });
    expect(broker.running).toBe(1);
    await broker.close();
  });
});

describe('[14.2] handler timeout, limits and data versions', () => {
  it('[14.2.1] a handler that takes longer than handlerTimeoutMs fails and goes to the dead letters', async () => {
    const broker = BrokerMemory.create('slow')
      .configure({ retries: 0, handlerTimeoutMs: 30 })
      .attach();
    await broker.connect();
    await broker.subscribe({
      topics: 'orders.order-slow',
      purpose: 'billing',
      handler: () => new Promise<void>(() => undefined),
    });
    await broker.publish('orders.order-slow', { data: 1 });
    await broker.drain();
    const dead = broker.native.get('orders.order-slow.dlq') ?? [];
    expect(dead).toHaveLength(1);
    expect(dead[0]?.headers['dlq-error']).toBe('HandlerTimeoutError');
    await broker.close();
  });

  it('[14.2.2] retries, waits and the timeout out of their limits are refused', async () => {
    for (const options of [
      { retries: 101 },
      { retryDelayMs: 300_001 },
      { retryMaxDelayMs: 3_600_000 },
      { handlerTimeoutMs: 0 },
    ]) {
      expect(() => BrokerMemory.create('limits').configure(options).attach()).toThrow(
        DeveloperError,
      );
      brokers.$testReset();
    }
    const broker = BrokerMemory.create('limits').configure({}).attach();
    await broker.connect();
    await expect(
      broker.subscribe({
        topics: 'orders.order-limited',
        purpose: 'billing',
        retries: 1000,
        handler: () => Promise.resolve(),
      }),
    ).rejects.toThrow(DeveloperError);
    await broker.close();
  });

  it('[14.2.3] a stop ends the wait between two tries; the message is not dead-lettered', async () => {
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
    expect(performance.now() - startedAt).toBeLessThan(1000);
    expect(tries).toBe(1);
    expect(broker.native.get('orders.order-stopped.dlq')).toEqual([]);
    await broker.close();
  });

  it('[14.2.4] a message with an invalid data-version is dropped; a missing one is 1', async () => {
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
    expect(got.map((m) => [m.data, m.dataVersion])).toEqual([
      ['2', 2],
      ['none', 1],
    ]);
    expect(broker.native.get('orders.order-versioned.dlq')).toEqual([]);
    await expect(
      broker.publish('orders.order-versioned', { data: 1, dataVersion: 0 }),
    ).rejects.toThrow(DeveloperError);
    await broker.close();
  });
});

describe('[14.3] hook requests', () => {
  it('[14.3.1] the answers of a new transport are read from the newest, never the past ones', async () => {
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
    expect(await transport.request('test.ping', { n: 1 })).toEqual({ n: 1 });
    const replies = broker.started.find((o) => o.topics.includes('leyyo.test.ping.reply'));
    expect(replies?.fromBeginning).toBe(false);
    await stop();
    await broker.close();
  });

  it('[14.3.2] a request waits until its answers are read, also when a new group starts late', async () => {
    const broker = GatedMemory.createGated('late-replies').configure({}).attach();
    broker.replyBlindMs = 300;
    await broker.connect();
    const stop = await brokerHookReplier(broker).answer('test.late', (data) =>
      Promise.resolve(data),
    );
    const transport = brokerHookTransport(broker, { instance: 'pod-2', timeoutMs: 3000 });
    expect(await transport.request('test.late', { n: 2 })).toEqual({ n: 2 });
    await stop();
    await broker.close();
  });
});
