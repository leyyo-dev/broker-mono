import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { asl, callDeadline, config, logger, testResets } from '@leyyo/core';
import {
  brokerMetrics,
  brokers,
  Producer,
  Publish,
  published,
  type ProduceOptions,
} from '@leyyo/broker';
import { openMemory } from './fixtures/support.ts';

afterEach(async () => {
  vi.useRealTimers();
  logger.$testReset();
  brokerMetrics.$testReset();
  brokers.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

const LATE = 'a broker message past its deadline is not handled';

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

  test('[broker-t478] a message whose deadline passes between two tries is not tried again and not sent to the dead letters; its one line names the last failure', async () => {
    vi.useFakeTimers();
    const broker = await openMemory('between-tries', { retries: 3, retryDelayMs: 1000 });
    const lines = logger.$testCapture();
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
    assert.equal((broker.native.get('orders.order-late.dlq') ?? []).length, 0);
    const warned = lines.filter((l) => l.message === LATE);
    assert.equal(warned.length, 1);
    testMatch.like(warned[0], { level: 'warn' });
    assert.ok(JSON.stringify(warned[0]).includes('down'));
    assert.ok(JSON.stringify(warned[0]).includes('"attempts":2'));
    await broker.close();
  });

  test('[broker-t479] a dead letter past its deadline is still read from the dead letters; a replay moves the others and drops it as expired', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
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
    // In time when it fails, late by the time of the replay.
    await broker.publish('orders.order-expired', { data: 1, deadline: Date.now() + 150 });
    await broker.publish('orders.order-expired', { data: 2 });
    await broker.drain();
    assert.equal((broker.native.get('orders.order-expired.dlq') ?? []).length, 2);
    await new Promise((resolve) => setTimeout(resolve, 200));
    isBroken = false;
    const lines = logger.$testCapture();
    for (const [moved, expired] of [
      [1, 1],
      [0, 0],
    ]) {
      // The replay's own context gets no deadline from the letters it reads.
      const result = await asl.run('test', async () => {
        const replayed = await broker.replay('orders.order-expired', { idleMs: 50 });
        assert.equal(callDeadline.remainingMs, undefined);
        return replayed;
      });
      testMatch.same(result, { topic: 'orders.order-expired', moved, expired });
      await broker.drain();
      // The late one never ran again, and the replay wrote no letter.
      testMatch.same(run, [2]);
      assert.equal((broker.native.get('orders.order-expired.dlq') ?? []).length, 2);
    }
    testMatch.same(dead, [undefined, undefined]);
    assert.equal(lines.filter((l) => l.message === LATE).length, 1);
    const counted = (infra.metrics.get('broker_messages_consumed_total')?.calls ?? [])
      .map((c) => c.labels)
      .filter((l) => l['result'] === 'expired');
    testMatch.same(counted, [
      { connection: 'late-letters', topic: 'orders.order-expired.dlq', result: 'expired' },
    ]);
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

  test('[broker-t481] a pushed message past its deadline is acknowledged as expired, unrun and without a dead letter; one within it runs with the time left', async () => {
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
      { isAcked: true, result: 'expired' },
      { isAcked: true, result: 'ok' },
    ]);
    assert.equal(left.length, 1);
    assert.ok((left[0] ?? 0) > 50_000 && (left[0] ?? 0) <= 60_000);
    assert.equal((broker.native.get('orders.order-pushed.dlq') ?? []).length, 0);
    await subscription.stop();
    await broker.close();
  });

  test('[broker-t485] a message that comes past its deadline is acknowledged unrun: no dead letter, one warning, counted as expired without a duration', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const broker = await openMemory('main', { retries: 3, retryDelayMs: 0 });
    const lines = logger.$testCapture();
    const run: number[] = [];
    await broker.subscribe<number>({
      topics: 'orders.offer-made',
      purpose: 'billing',
      handler: (m) => {
        run.push(m.data);
        return Promise.resolve();
      },
    });
    await broker.publish('orders.offer-made', { data: 1, deadline: Date.now() - 5 });
    await broker.publish('orders.offer-made', { data: 2, deadline: Date.now() + 60_000 });
    await broker.drain();
    testMatch.same(run, [2]);
    assert.equal((broker.native.get('orders.offer-made.dlq') ?? []).length, 0);
    const labels = { connection: 'main', topic: 'orders.offer-made' };
    testMatch.same(
      (infra.metrics.get('broker_messages_consumed_total')?.calls ?? []).map((c) => c.labels),
      [
        { ...labels, result: 'expired' },
        { ...labels, result: 'ok' },
      ],
    );
    // Only the handled one has a duration.
    assert.equal(infra.metrics.get('broker_message_duration_seconds')?.calls.length, 1);
    const warned = lines.filter((l) => l.message === LATE);
    assert.equal(warned.length, 1);
    testMatch.like(warned[0], { level: 'warn' });
    assert.equal(lines.filter((l) => l.level === 'error').length, 0);
    await broker.close();
  });

  test('[broker-t486] a late message with an event id is settled: its second copy is dropped as a duplicate, not counted as expired again', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const broker = await openMemory('main', { eager: false });
    let calls = 0;
    const subscription = await broker.subscribe({
      topics: 'orders.order-copied',
      purpose: 'billing',
      mode: 'push',
      handler: () => {
        calls++;
        return Promise.resolve();
      },
    });
    const wire = {
      value: '1',
      headers: { deadline: new Date(Date.now() - 1).toISOString(), 'event-id': 'e-1' },
    };
    const outcomes = [
      ...(await subscription.deliver('orders.order-copied', [wire])),
      ...(await subscription.deliver('orders.order-copied', [wire])),
    ];
    testMatch.same(outcomes, [
      { isAcked: true, result: 'expired' },
      { isAcked: true, result: 'ok' },
    ]);
    assert.equal(calls, 0);
    assert.equal(infra.metrics.get('broker_messages_consumed_total')?.calls.length, 1);
    assert.equal(infra.metrics.get('broker_messages_duplicate_total')?.calls.length, 1);
    await subscription.stop();
    await broker.close();
  });
});
