import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  connections,
  DeveloperError,
  isolated,
  IsolatedAbortedError,
  testResets,
  tracing,
  type IsolatedRunOptions,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { BrokerHost, brokers, type BrokerMessage } from '@leyyo/broker';
import type { RentalReport } from './fixtures/isolated/rental-report.ts';
import { openMemory, RefusingBroker } from './fixtures/support.ts';
import { FakeTracer } from './fixtures/fake-tracer.ts';

afterEach(async () => {
  connections.$testReset();
  brokers.$testReset();
  await testResets.$testRun();
});

/** The worker loads the TypeScript sources, as the test process does. */
const OPTIONS: IsolatedRunOptions = {
  execArgv: ['--conditions=@leyyo/broker-mono', '--import', 'tsx'],
};
const report = isolated.entry<RentalReport>(
  'broker-test.RentalReport',
  new URL('./fixtures/isolated/rental-report.ts', import.meta.url),
);

describe('isolated workers', { timeout: 30_000 }, () => {
  test('[broker-t353] a publish in an isolated worker goes out on the main thread connection with the call context; its error comes back', async () => {
    const main = await openMemory();
    const host = new BrokerHost();
    await host.connect();
    const received: BrokerMessage[] = [];
    await main.subscribe({
      topics: 'rentals.bike-rented',
      purpose: 'isolated-test',
      handler: (message) => {
        received.push(message);
        return Promise.resolve();
      },
    });
    const { workerId, callerId } = await asl.run('cron', async () => ({
      workerId: await report.run('publish', ['b-7'], OPTIONS),
      callerId: asl.correlationId,
    }));
    assert.equal(workerId, callerId);
    await testTool.until(() => received.length === 1);
    const [message] = received;
    assert.deepEqual(message?.data, { bikeId: 'b-7' });
    assert.equal(message.key, 'b-7');
    assert.equal(message.headers['correlation-id'], callerId);

    const refused = await report.run('publishReserved', [], OPTIONS).then(
      () => undefined,
      (e: unknown) => e,
    );
    assert.ok(refused instanceof DeveloperError);
    assert.equal(refused.code, 'leyyo.broker.reserved-header');
    assert.match(refused.stack ?? '', /<isolated main thread> \(relay leyyo\.broker\.publish\)/);
    await host.close();
    assert.equal(isolated.relay.has('leyyo.broker.publish'), false);
  });

  test('[broker-t465] the publishes a worker starts at once leave the main thread in the order it made them', async () => {
    const main = await openMemory();
    const host = new BrokerHost();
    await host.connect();
    const received: string[] = [];
    await main.subscribe({
      topics: 'rentals.bike-rented',
      purpose: 'isolated-order',
      handler: (message) => {
        received.push((message.data as { bikeId: string }).bikeId);
        return Promise.resolve();
      },
    });
    await report.run('publishAtOnce', [20], OPTIONS);
    await testTool.until(() => received.length === 20);
    assert.deepEqual(
      received,
      Array.from({ length: 20 }, (_, index) => `b-${String(index)}`),
    );
    await host.close();
  });

  test('[broker-t466] the trace of the worker reaches the publish of the main thread (traceparent)', async () => {
    tracing.use(new FakeTracer());
    const main = await openMemory();
    const host = new BrokerHost();
    await host.connect();
    const received: BrokerMessage[] = [];
    await main.subscribe({
      topics: 'rentals.bike-rented',
      purpose: 'isolated-trace',
      handler: (message) => {
        received.push(message);
        return Promise.resolve();
      },
    });
    const traceId = '4bf92f3577b34da6a3ce929d0e0e4736';
    await report.run('publishTraced', [traceId], OPTIONS);
    await testTool.until(() => received.length === 1);
    assert.match(String(received[0]?.headers['traceparent']), new RegExp(`^00-${traceId}-`));
    await host.close();
  });

  test('[broker-t374] brokers.get(name) in a worker stands for the main thread broker: publish and publishMany go out there, nothing opens in the worker', async () => {
    const events = await openMemory('events');
    const host = new BrokerHost();
    await host.connect();
    const received: BrokerMessage[] = [];
    await events.subscribe({
      topics: 'rentals.bike-rented',
      purpose: 'isolated-test',
      handler: (message) => {
        received.push(message);
        return Promise.resolve();
      },
    });
    const { seen, callerId } = await asl.run('cron', async () => ({
      seen: await report.run('publishByHand', ['events', 'b-3'], OPTIONS),
      callerId: asl.correlationId,
    }));
    // The worker attached nothing, opened nothing and subscribes nothing.
    assert.deepEqual(seen, {
      attached: 0,
      isConnected: false,
      subscribe: 'leyyo.broker.worker-call',
      connect: 'leyyo.broker.worker-call',
      native: 'leyyo.broker.worker-call',
    });
    await testTool.until(() => received.length === 2);
    assert.deepEqual(
      received.map((m) => m.data),
      [{ bikeId: 'b-3' }, { bikeId: 'b-3-2' }],
    );
    const [first] = received;
    assert.ok(first !== undefined);
    assert.equal(first.key, 'b-3');
    assert.equal(first.headers['correlation-id'], callerId);

    // A name the main thread has not is its error, revived in the worker.
    const missing = await report.run('publishByHand', ['nowhere', 'b-4'], OPTIONS).then(
      () => undefined,
      (e: unknown) => e,
    );
    assert.ok(missing instanceof DeveloperError);
    assert.equal(missing.code, 'leyyo.broker.not-found');
    await host.close();
  });

  test('[broker-t375] ensureTopics in a worker creates the topics on the main thread broker; its error comes back', async () => {
    const main = await openMemory();
    const host = new BrokerHost();
    await host.connect();
    assert.equal(isolated.relay.has('leyyo.broker.ensure-topics'), true);
    await report.run('ensureTopics', [['rentals.bike-returned']], OPTIONS);
    assert.equal(main.native.has('rentals.bike-returned'), true);

    const refused = await report.run('ensureTopics', [['Bad Topic']], OPTIONS).then(
      () => undefined,
      (e: unknown) => e,
    );
    assert.ok(refused instanceof DeveloperError);
    assert.equal(refused.code, 'leyyo.broker.invalid-topic');
    assert.match(
      refused.stack ?? '',
      /<isolated main thread> \(relay leyyo\.broker\.ensure-topics\)/,
    );
    await host.close();
    assert.equal(isolated.relay.has('leyyo.broker.ensure-topics'), false);
  });

  test('[broker-t376] replay in a worker moves the dead letters on the main thread broker and answers its result', async () => {
    const main = await openMemory('main', { retries: 0 });
    const host = new BrokerHost();
    await host.connect();
    let isBroken = true;
    const handled: unknown[] = [];
    await main.subscribe({
      topics: 'rentals.bike-rented',
      purpose: 'isolated-replay',
      handler: (message) => {
        if (isBroken) {
          return Promise.reject(new DeveloperError('test-broken', 'broken on purpose'));
        }
        handled.push(message.data);
        return Promise.resolve();
      },
    });
    await main.publish('rentals.bike-rented', { data: 1 });
    await main.publish('rentals.bike-rented', { data: 2 });
    await main.drain();
    isBroken = false;
    const result = await report.run('replay', ['rentals.bike-rented', 1], OPTIONS);
    assert.deepEqual(result, { topic: 'rentals.bike-rented', moved: 1, expired: 0 });
    await testTool.until(() => handled.length === 1);
    assert.deepEqual(handled, [1]);
    await host.close();
    assert.equal(isolated.relay.has('leyyo.broker.replay'), false);
  });

  test('[broker-t653] a worker lists, discards and replays single dead letters on the main thread broker', async () => {
    const main = await openMemory('main', { retries: 0 });
    const host = new BrokerHost();
    await host.connect();
    let isBroken = true;
    const handled: unknown[] = [];
    await main.subscribe({
      topics: 'rentals.bike-rented',
      purpose: 'isolated-letters',
      handler: (message) => {
        if (isBroken) {
          return Promise.reject(new DeveloperError('test-broken', 'broken on purpose'));
        }
        handled.push(message.data);
        return Promise.resolve();
      },
    });
    for (const data of [1, 2, 3]) {
      await main.publish('rentals.bike-rented', { data });
    }
    await main.drain();
    isBroken = false;
    assert.deepEqual(await report.run('pickLetters', ['rentals.bike-rented'], OPTIONS), {
      left: 1,
      moved: 1,
    });
    await testTool.until(() => handled.length === 1);
    assert.deepEqual(handled, [2]);
    await host.close();
    assert.equal(isolated.relay.has('leyyo.broker.discard-dead-letter'), false);
  });

  test('[broker-t377] an abort of the worker call never stops a publish the main thread began: the message still goes out', async () => {
    const main = RefusingBroker.refusing().configure({}).attach();
    await main.connect();
    const host = new BrokerHost();
    await host.connect();
    const received: BrokerMessage[] = [];
    await main.subscribe({
      topics: 'rentals.bike-rented',
      purpose: 'isolated-abort',
      handler: (message) => {
        received.push(message);
        return Promise.resolve();
      },
    });
    let release: () => void = () => undefined;
    main.sendGate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const controller = new AbortController();
    const call = report.run('publish', ['b-9'], { ...OPTIONS, signal: controller.signal }).then(
      () => undefined,
      (e: unknown) => e,
    );
    // The main thread's publish is under way, held in the driver's send.
    await testTool.until(() => main.sendsBegun === 1, { timeoutMs: 20_000 });
    controller.abort();
    assert.ok((await call) instanceof IsolatedAbortedError);
    // The worker is gone; the publish it began on the main thread is not.
    await testTool.until(() => isolated.running === 0, { timeoutMs: 20_000 });
    release();
    await testTool.until(() => received.length === 1);
    assert.deepEqual(received[0]?.data, { bikeId: 'b-9' });
    await host.close();
  });
});
