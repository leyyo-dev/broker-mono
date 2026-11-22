import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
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
