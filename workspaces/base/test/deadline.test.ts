import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { asl, callDeadline } from '@leyyo/core';
import { brokers, Producer, Publish, published, type ProduceOptions } from '@leyyo/broker';
import { openMemory } from './fixtures/support.ts';

afterEach(() => {
  vi.useRealTimers();
  brokers.$testReset();
});

const DEAD = 'leyyo.broker.BrokerDeadlinePassedError';

describe('the deadline of a message', () => {
  test('[broker-t476] a publish writes its deadline as ISO 8601 in UTC, from a Date or epoch milliseconds, and refuses a Deadline header of the caller and a value that is no time', async () => {
    const broker = await openMemory();
    const at = Date.UTC(2099, 0, 2, 3, 4, 5, 250);
    await broker.publish('orders.order-timed', { data: 1, deadline: new Date(at) });
    await broker.publish('orders.order-timed', { data: 2, deadline: at + 0.7 });
    await broker.publish('orders.order-timed', { data: 3 });
    const sent = broker.native.get('orders.order-timed') ?? [];
    testMatch.same(
      sent.map((m) => m.headers[callDeadline.messageHeader]),
      ['2099-01-02T03:04:05.250Z', '2099-01-02T03:04:05.250Z', undefined],
    );
    for (const name of ['Deadline', 'deadline']) {
      assert.equal(
        await testTool.rejectionCodeOf(
          broker.publish('orders.order-timed', { data: 4, headers: { [name]: 'soon' } }),
        ),
        'leyyo.broker.reserved-header',
      );
    }
    assert.equal(
      await testTool.rejectionCodeOf(
        broker.publish('orders.order-timed', { data: 5, deadline: Number.NaN }),
      ),
      'leyyo.core.call-deadline.invalid-time',
    );
    assert.equal(sent.length, 3);
    await broker.close();
  });

  test('[broker-t477] the deadline of the publishing call is never written to a message, and a message without one runs without a deadline', async () => {
    const broker = await openMemory();
    const left: (number | undefined)[] = [];
    await broker.subscribe({
      topics: 'orders.order-outlived',
      purpose: 'billing',
      handler: () => {
        left.push(callDeadline.remainingMs);
        return Promise.resolve();
      },
    });
    await asl.run('test', async () => {
      callDeadline.set(50);
      await broker.publish('orders.order-outlived', { data: 1 });
    });
    await broker.drain();
    const [sent] = broker.native.get('orders.order-outlived') ?? [];
    assert.equal(sent?.headers[callDeadline.messageHeader], undefined);
    assert.equal(sent?.headers[callDeadline.header], undefined);
    testMatch.same(left, [undefined]);
    await broker.close();
  });

  test('[broker-t478] a message whose deadline passes between two tries is not tried again and goes to the dead letters', async () => {
    vi.useFakeTimers();
    const broker = await openMemory('between-tries', { retries: 3, retryDelayMs: 1000 });
    let calls = 0;
    await broker.subscribe({
      topics: 'orders.order-late',
      purpose: 'billing',
      handler: () => {
        calls++;
        return Promise.reject(new Error('down'));
      },
    });
    await broker.publish('orders.order-late', { data: 1, deadline: Date.now() + 1500 });
    await vi.advanceTimersByTimeAsync(60_000);
    // Tries at 0 and 1000 ms; the third would begin at 3000 ms, past the deadline.
    assert.equal(calls, 2);
    const [dead, ...more] = broker.native.get('orders.order-late.dlq') ?? [];
    assert.equal(more.length, 0);
    testMatch.like(dead?.headers, { 'dlq-error': DEAD, 'dlq-attempts': '2' });
    await broker.close();
  });

  test('[broker-t479] a dead letter past its deadline is still read from the dead letters, and a replay moves the others and leaves it there', async () => {
    const broker = await openMemory('late-letters', { retries: 0 });
    let isBroken = true;
    const run: number[] = [];
    const dead: (number | undefined)[] = [];
    await broker.subscribe<number>({
      topics: 'orders.order-expired',
      purpose: 'billing',
      handler: (m) => {
        if (isBroken) {
          return Promise.reject(new Error('down'));
        }
        run.push(m.data);
        return Promise.resolve();
      },
    });
    await broker.subscribe<number>({
      topics: 'orders.order-expired.dlq',
      purpose: 'dead-letters',
      handler: () => {
        // Read past its deadline: the reader's call has none of the message.
        dead.push(callDeadline.remainingMs);
        return Promise.resolve();
      },
    });
    await broker.publish('orders.order-expired', { data: 1, deadline: Date.now() - 1000 });
    await broker.publish('orders.order-expired', { data: 2 });
    await broker.drain();
    isBroken = false;
    // The memory broker keeps what was read too, as a log does: the last one is what a replay left.
    const lastLetter = (): Readonly<Record<string, string>> | undefined =>
      (broker.native.get('orders.order-expired.dlq') ?? []).at(-1)?.headers;
    for (const moved of [1, 0]) {
      // The replay's own context gets no deadline from the letters it reads.
      const result = await asl.run('test', async () => {
        const replayed = await broker.replay('orders.order-expired', { idleMs: 50 });
        assert.equal(callDeadline.remainingMs, undefined);
        return replayed;
      });
      assert.equal(result.moved, moved);
      await broker.drain();
      assert.ok(dead.length >= 2 && dead.every((d) => d === undefined));
      // The late one never ran: it was put back among the dead letters, under its own error.
      testMatch.same(run, [2]);
      testMatch.like(lastLetter(), { 'dlq-error': DEAD, 'dlq-attempts': '0' });
      assert.equal(typeof lastLetter()?.['dlq-replay'], 'string');
    }
    await broker.close();
  });

  test('[broker-t480] a @Publish method takes the deadline of its message from its caller', async () => {
    @Producer()
    class TimedProducer {
      @Publish('orders.order-promised')
      promised(data: { orderId: string }, options?: ProduceOptions): Promise<void> {
        return published(data, options);
      }
    }
    const broker = await openMemory();
    const producer = new TimedProducer();
    await producer.promised({ orderId: 'o1' }, { deadline: new Date('2099-05-06T07:08:09Z') });
    await producer.promised({ orderId: 'o2' });
    testMatch.same(
      (broker.native.get('orders.order-promised') ?? []).map(
        (m) => m.headers[callDeadline.messageHeader],
      ),
      ['2099-05-06T07:08:09.000Z', undefined],
    );
    await broker.close();
  });

  test('[broker-t481] a pushed message past its deadline is acknowledged as a dead letter, unrun; one within it runs with the time left', async () => {
    const broker = await openMemory('pushed', { eager: false });
    const left: (number | undefined)[] = [];
    const subscription = await broker.subscribe({
      topics: 'orders.order-pushed',
      purpose: 'billing',
      mode: 'push',
      handler: () => {
        left.push(callDeadline.remainingMs);
        return Promise.resolve();
      },
    });
    const wire = (at: number): { value: string; headers: Record<string, string> } => ({
      value: '1',
      // As a platform hands it over: the header name in lower case.
      headers: { deadline: new Date(at).toISOString() },
    });
    const outcomes = await subscription.deliver('orders.order-pushed', [
      wire(Date.now() - 1),
      wire(Date.now() + 60_000),
    ]);
    testMatch.same(outcomes, [
      { isAcked: true, result: 'dead-letter' },
      { isAcked: true, result: 'ok' },
    ]);
    assert.equal(left.length, 1);
    assert.ok((left[0] ?? 0) > 50_000 && (left[0] ?? 0) <= 60_000);
    assert.equal(broker.native.get('orders.order-pushed.dlq')?.[0]?.headers['dlq-error'], DEAD);
    await subscription.stop();
    await broker.close();
  });
});
