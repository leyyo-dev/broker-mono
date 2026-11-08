import { afterEach, describe, expect, it } from 'vitest';
import { brokers } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

afterEach(() => {
  brokers.$testReset();
});

describe('[8.1] back-off', () => {
  it('[8.1.1] the wait doubles with every try, up to the longest wait', async () => {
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
    expect(times).toHaveLength(5);
    // 40, 80, then 160 and 320 capped at 100; timers never fire early, they may fire late.
    [40, 80, 100, 100].forEach((least, index) => {
      expect(gaps[index]).toBeGreaterThanOrEqual(least - 2);
    });
    expect(gaps[3]).toBeLessThan(160);
    expect(broker.native.get('orders.order-failed.dlq')).toHaveLength(1);
    await broker.close();
  });

  it('[8.1.2] the broker rejects a negative longest wait', () => {
    expect(() => BrokerMemory.create('bad').configure({ retryMaxDelayMs: -1 }).attach()).toThrow();
  });
});
