import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

afterEach(() => {
  brokers.$testReset();
});

describe('back-off', () => {
  test('[broker-t180] the wait doubles with every try, up to the longest wait', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const times: number[] = [];
    await broker.subscribe({
      topics: 'orders.order-failed',
      purpose: 'retrying',
      retries: 4,
      retryDelayMs: 40,
      retryMaxDelayMs: 100,
      handler: () => {
        times.push(performance.now());
        return Promise.reject(new Error('down'));
      },
    });
    await broker.publish('orders.order-failed', { data: 1 });
    await broker.drain();
    const gaps = times.slice(1).map((t, index) => t - (times[index] ?? t));
    assert.equal(times.length, 5);
    // 40, 80, then 160 and 320 capped at 100; timers never fire early, they may fire late.
    [40, 80, 100, 100].forEach((least, index) => {
      assert.ok((gaps[index] ?? NaN) >= least - 2);
    });
    assert.ok((gaps[3] ?? NaN) < 160);
    assert.equal(broker.native.get('orders.order-failed.dlq')?.length, 1);
    await broker.close();
  });

  test('[broker-t181] the broker rejects a negative longest wait', () => {
    assert.throws(() => BrokerMemory.create('bad').configure({ retryMaxDelayMs: -1 }).attach());
  });

  test('[broker-t182] the waits of a reconnect double from 1 s up to 30 s, spread by 20 % at most', () => {
    const broker = BrokerMemory.create('reconnect').configure({}).attach();
    const delayOf = (failures: number): number =>
      (broker as unknown as { retryDelayOf(failures: number): number }).retryDelayOf(failures);
    [1000, 2000, 4000, 8000, 16_000, 30_000, 30_000].forEach((base, index) => {
      for (let round = 0; round < 20; round++) {
        const wait = delayOf(index + 1);
        assert.ok(
          wait >= base * 0.8 && wait <= base * 1.2,
          `${String(index + 1)}: ${String(wait)}`,
        );
      }
    });
  });
});

describe('redeliveries of the broker', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  /** A handler that never ends on its first call (it ignores its signal), then does `next`. */
  const stuckOnce = (
    next: () => Promise<void>,
  ): { handler: () => Promise<void>; calls: () => number } => {
    let count = 0;
    return {
      handler: () => {
        count++;
        return count === 1 ? new Promise<void>(() => undefined) : next();
      },
      calls: () => count,
    };
  };

  test('[broker-t293] a message given back as often as it may be tried goes to the dead letters untried', async () => {
    vi.useFakeTimers();
    const broker = BrokerMemory.create('given-back')
      .configure({ retries: 0, retryDelayMs: 0, handlerTimeoutMs: 1000, handlerGraceMs: 500 })
      .attach();
    await broker.connect();
    const stuck = stuckOnce(() => Promise.resolve());
    await broker.subscribe({
      topics: 'orders.order-given',
      purpose: 'billing',
      handler: stuck.handler,
    });
    await broker.publish('orders.order-given', { data: 1 });
    await vi.advanceTimersByTimeAsync(10_000);
    // The stuck try failed back to the driver: not a dead letter yet.
    testMatch.same(broker.native.get('orders.order-given.dlq'), []);
    // The next publish brings the first message again, as its second delivery.
    await broker.publish('orders.order-given', { data: 2 });
    await vi.advanceTimersByTimeAsync(10_000);
    const dead = broker.native.get('orders.order-given.dlq') ?? [];
    const [first] = dead;
    assert.equal(dead.length, 1);
    assert.ok(first !== undefined);
    assert.equal(first.value, '1');
    assert.equal(first.headers['dlq-error'], 'leyyo.broker.BrokerDeliveryLimitError');
    assert.equal(first.headers['dlq-attempts'], '1');
    // Untried on its second delivery; only the second message ran.
    assert.equal(stuck.calls(), 2);
    await broker.close();
  });

  test('[broker-t294] a redelivered message gets only the tries its earlier deliveries left', async () => {
    vi.useFakeTimers();
    const broker = BrokerMemory.create('tries-left')
      .configure({ retries: 2, retryDelayMs: 0, handlerTimeoutMs: 1000, handlerGraceMs: 500 })
      .attach();
    await broker.connect();
    const stuck = stuckOnce(() => Promise.reject(new Error('down')));
    await broker.subscribe({
      topics: 'orders.order-left',
      purpose: 'billing',
      handler: stuck.handler,
    });
    await broker.publish('orders.order-left', { data: 1 });
    await vi.advanceTimersByTimeAsync(10_000);
    await broker.publish('orders.order-left', { data: 2 });
    await vi.advanceTimersByTimeAsync(10_000);
    const dead = (broker.native.get('orders.order-left.dlq') ?? []).filter((d) => d.value === '1');
    assert.equal(dead.length, 1);
    // One try on the first delivery, two on the second: three in all, as `retries: 2` allows.
    const [first] = dead;
    assert.ok(first !== undefined);
    assert.equal(first.headers['dlq-attempts'], '3');
    assert.equal(first.headers['dlq-error'], 'Error');
    await broker.close();
  });

  test('[broker-t295] a dead letter whose handler fails stays and comes again', async () => {
    const broker = BrokerMemory.create('kept').configure({ retries: 0, retryDelayMs: 0 }).attach();
    await broker.connect();
    await broker.subscribe({
      topics: 'orders.order-kept',
      purpose: 'billing',
      handler: () => Promise.reject(new Error('down')),
    });
    const seen: unknown[] = [];
    let isFailing = true;
    await broker.subscribe({
      topics: 'orders.order-kept.dlq',
      purpose: 'dlq-reader',
      fromBeginning: true,
      retryMaxDelayMs: 10,
      handler: (m) => {
        seen.push(m.data);
        return isFailing ? Promise.reject(new Error('still down')) : Promise.resolve();
      },
    });
    await broker.publish('orders.order-kept', { data: 1 });
    await broker.drain();
    testMatch.same(seen, [1]);
    // Not acknowledged: the next dead letter brings the first one again before itself.
    isFailing = false;
    await broker.publish('orders.order-kept', { data: 2 });
    // The dead letter is written while the first group drains; the reader's turn follows it.
    await broker.drain();
    await broker.drain();
    testMatch.same(seen, [1, 1, 2]);
    await broker.close();
  });
});
