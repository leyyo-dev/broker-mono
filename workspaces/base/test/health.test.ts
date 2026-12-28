import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  connections,
  DeveloperError,
  Input,
  logger,
  Output,
  ServiceUnavailableError,
  tasks,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerAuthenticationError,
  BrokerHost,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  BrokerTimeoutError,
  BrokerUnavailableError,
  brokers,
  Listener,
  listeners,
  OnEvent,
  Producer,
  Publish,
  published,
  brokerMetrics,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { FlakyBroker, RefusingBroker } from './fixtures/support.ts';

afterEach(async () => {
  vi.useRealTimers();
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('health checks', () => {
  // Last: its listener and producer stay in the registry, bound to the broker `events`.
  test('[broker-t130] an optional broker that cannot open lets the start go on, fails fast, comes back and subscribes its listeners', async () => {
    vi.useFakeTimers();
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Listener({ broker: 'events', purpose: 'audit' })
    class AuditListener {
      @OnEvent('audits.entry-written')
      @Input('number')
      @Output('undefined')
      written(data: number): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    @Producer({ broker: 'events' })
    class AuditProducer {
      @Publish('audits.entry-written')
      written(data: unknown): Promise<void> {
        return published(data);
      }
    }
    const infra = testTool.infra();
    const events = FlakyBroker.flaky('events').configure({}).optional().attach();
    events.failOpen = new BrokerUnavailableError({ connection: 'events', op: 'connect' });
    const host = new BrokerHost();
    await host.connect();
    assert.equal(listeners.list().length, 0);
    const check = infra.checks.get('broker-events');
    assert.equal(check?.critical, false);
    assert.equal(check.connection?.isRequired, false);
    // The listeners are prepared before the producers are declared: they decide the opens.
    testMatch.same(check.connection.users, [AuditListener.name, AuditProducer.name]);
    await assert.rejects(check.check(new AbortController().signal));
    await assert.rejects(
      events.publish('audits.entry-written', { data: 1 }),
      BrokerUnavailableError,
    );
    events.failOpen = undefined;
    await vi.advanceTimersByTimeAsync(1000);
    assert.equal(connections.find('broker', 'events')?.isUp, true);
    assert.equal(listeners.list().length, 1);
    await events.publish('audits.entry-written', { data: 2 });
    await events.drain();
    testMatch.same(got, [2]);
    await host.close();
  });
});

describe('tasks of leyyo run', () => {
  // After broker-t130: its listener and producer stay in the registry, bound to the broker `events`.
  test('[broker-t131] a task run declares the producers but subscribes no listener; the broker opens on its first publish', async () => {
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Listener({ broker: 'events', purpose: 'report' })
    class ReportListener {
      @OnEvent('reports.report-made')
      @Input('number')
      @Output('undefined')
      made(data: number): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    assert.equal(ReportListener.name, 'ReportListener');
    const events = BrokerMemory.create('events').configure({ eager: false }).attach();
    const declare = vi.spyOn(events, 'declare');
    tasks.$testRequest('broker.replay');
    try {
      const host = new BrokerHost();
      await host.connect();
      // No listener is mounted in a task, so nothing opens the broker at start.
      assert.equal(events.isConnected, false);
      testMatch.same(declare.mock.calls, testMatch.someOf([['audits.entry-written']]));
      assert.equal(listeners.list().length, 0);
      await events.publish('reports.report-made', { data: 1 });
      assert.equal(events.isConnected, true);
      await events.drain();
      testMatch.same(got, []);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});

describe('what a failed call tells of the broker', () => {
  // After broker-t131: its listeners stay in the registry, bound to the broker `events`.
  test('[broker-t132] a throttled, timed-out or too large publish fails that call only; the connection stays up', async () => {
    config.load({ sources: [testTool.source()] });
    const events = RefusingBroker.refusing('events').configure({}).optional().attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      events.failSend = Object.assign(new Error('throttled'), { code: 'quota' });
      const busy = await events
        .publish('audits.entry-written', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(busy instanceof BrokerQuotaError);
      assert.equal(busy.params['$status'], 429);
      assert.ok(!(busy instanceof ServiceUnavailableError));
      events.failSend = Object.assign(new Error('timed out'), { code: 'timeout' });
      const late = await events
        .publish('audits.entry-written', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(late instanceof BrokerTimeoutError);
      assert.equal(late.params['$status'], 504);
      events.failSend = Object.assign(new Error('too large'), { code: 'size' });
      const big = await events
        .publish('audits.entry-written', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(big instanceof BrokerMessageTooLargeError);
      assert.equal(big.params['$status'], 413);
      assert.equal(connections.find('broker', 'events')?.isUp, true);
      events.failSend = new Error('connection reset');
      await assert.rejects(
        events.publish('audits.entry-written', { data: 1 }),
        BrokerUnavailableError,
      );
      assert.equal(connections.find('broker', 'events')?.isUp, false);
    } finally {
      await host.close();
    }
  });
});

describe('the time limit of a call and the health check', () => {
  test('[broker-t133] a publish past callTimeoutMs fails with BrokerTimeoutError (504); the connection stays up', async () => {
    config.load({ sources: [testTool.source()] });
    const events = RefusingBroker.refusing('events')
      .configure({ callTimeoutMs: 20 })
      .optional()
      .attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      events.sendGate = new Promise(() => undefined);
      const late = await events
        .publish('audits.entry-written', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(late instanceof BrokerTimeoutError);
      assert.equal(late.params['$status'], 504);
      testMatch.like(late.params, {
        connection: 'events',
        driver: 'memory',
        op: 'publish',
        timeoutMs: 20,
      });
      assert.equal(connections.find('broker', 'events')?.isUp, true);
    } finally {
      events.sendGate = undefined;
      await host.close();
    }
  });

  test('[broker-t134] a consumer that starts after its call timed out is stopped at once', async () => {
    const broker = RefusingBroker.refusing('late').configure({ callTimeoutMs: 20 }).attach();
    await broker.connect();
    let open: () => void = () => undefined;
    broker.consumeGate = new Promise((resolve) => {
      open = resolve;
    });
    await assert.rejects(
      broker.subscribe({
        topics: 'orders.order-created',
        purpose: 'late',
        handler: () => Promise.resolve(),
      }),
      BrokerTimeoutError,
    );
    open();
    await testTool.settle(5);
    assert.equal(broker.running, 0);
    await broker.close();
  });

  test('[broker-t135] the health check asks the server; no answer within callTimeoutMs is BrokerTimeoutError, a refused grant BrokerAuthenticationError', async () => {
    const broker = RefusingBroker.refusing('pinged').configure({ callTimeoutMs: 20 }).attach();
    await broker.connect();
    let asked = 0;
    broker.answer = () => {
      asked++;
      return Promise.resolve();
    };
    await broker.ping();
    assert.equal(asked, 1);
    broker.answer = () => new Promise(() => undefined);
    await assert.rejects(broker.ping(), BrokerTimeoutError);
    broker.answer = () => Promise.reject(Object.assign(new Error('denied'), { code: 'auth' }));
    await assert.rejects(broker.ping(), BrokerAuthenticationError);
    broker.answer = () => Promise.reject(new Error('connection reset'));
    await assert.rejects(broker.ping(), BrokerUnavailableError);
    await broker.close();
    await assert.rejects(broker.ping(), BrokerUnavailableError);
  });

  test('[broker-t645] an error of the library at the open is the error of the area, with it as the cause; a developer error stays', async () => {
    const broker = RefusingBroker.refusing('refused-open').configure({}).attach();
    const reset = new Error('connection reset');
    broker.failOpen = reset;
    const error = await testTool.rejectionOf(broker.connect());
    assert.ok(error instanceof BrokerUnavailableError);
    assert.equal(error.$causes[0], reset);
    testMatch.like(error.params, { connection: 'refused-open', op: 'connect' });
    broker.failOpen = Object.assign(new Error('denied'), { code: 'auth' });
    await assert.rejects(broker.connect(), BrokerAuthenticationError);
    const own = new DeveloperError('leyyo.test.setup', 'A wrong setup', { hint: 'h', fix: 'f' });
    broker.failOpen = own;
    assert.equal(await testTool.rejectionOf(broker.connect()), own);
    broker.failOpen = undefined;
    await broker.connect();
    assert.equal(broker.isConnected, true);
    await broker.close();
  });

  test('[broker-t136] an open past callTimeoutMs fails with BrokerTimeoutError; the open that ends later leaves the broker open', async () => {
    const broker = RefusingBroker.refusing('slow-open').configure({ callTimeoutMs: 20 }).attach();
    let open: () => void = () => undefined;
    broker.openGate = new Promise((resolve) => {
      open = resolve;
    });
    await assert.rejects(broker.connect(), BrokerTimeoutError);
    assert.equal(broker.isConnected, false);
    open();
    await testTool.settle(5);
    assert.equal(broker.isConnected, true);
    await broker.close();
  });

  test('[broker-t449] a close while the driver loads its SDK rejects the opening connect with BrokerUnavailableError', async () => {
    const broker = RefusingBroker.refusing('closed-open').configure({ callTimeoutMs: 0 }).attach();
    let open: () => void = () => undefined;
    broker.openGate = new Promise((resolve) => {
      open = resolve;
    });
    const connecting = broker.connect().then(
      () => undefined,
      (e: unknown) => e,
    );
    await testTool.until(() => broker.opensBegun === 1);
    await broker.close();
    open();
    const error = await connecting;
    assert.ok(error instanceof BrokerUnavailableError, String(error));
    assert.equal(error.params['op'], 'connect');
    assert.equal(broker.isConnected, false);
  });

  test('[broker-t137] callTimeoutMs 0 turns the limit off; a value out of its range is refused', async () => {
    const broker = RefusingBroker.refusing('unbounded').configure({ callTimeoutMs: 0 }).attach();
    await broker.connect();
    let open: () => void = () => undefined;
    broker.sendGate = new Promise((resolve) => {
      open = resolve;
    });
    const publishing = broker.publish('audits.entry-written', { data: 1 });
    await testTool.settle(30);
    open();
    await publishing;
    await broker.close();
    for (const callTimeoutMs of [-1, 3_600_001, 1.5]) {
      assert.throws(
        () => BrokerMemory.create('bad-limit').configure({ callTimeoutMs }).attach(),
        DeveloperError,
      );
      brokers.$testReset();
    }
  });

  test('[broker-t138] refused credentials or grants fail the call with BrokerAuthenticationError; the connection stays up', async () => {
    config.load({ sources: [testTool.source()] });
    const events = RefusingBroker.refusing('events').configure({}).optional().attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      events.failSend = Object.assign(new Error('not authorized'), { code: 'auth' });
      const refused = await events
        .publish('audits.entry-written', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(refused instanceof BrokerAuthenticationError);
      assert.ok(!(refused instanceof ServiceUnavailableError));
      assert.equal(connections.find('broker', 'events')?.isUp, true);
    } finally {
      await host.close();
    }
  });
  test('[broker-t139] a close whose connection never closes ends within callTimeoutMs and says so once', async () => {
    const lines = logger.$testCapture();
    try {
      const broker = RefusingBroker.refusing('stuck-close')
        .configure({ callTimeoutMs: 30 })
        .attach();
      await broker.connect();
      broker.closeGate = new Promise(() => undefined);
      const started = Date.now();
      await broker.close();
      assert.ok(Date.now() - started < 1000);
      assert.equal(broker.isConnected, false);
      assert.equal(
        lines.filter((l) => l.message.startsWith('a broker did not close within callTimeoutMs'))
          .length,
        1,
      );
    } finally {
      logger.$testReset();
    }
  });
  test('[broker-t140] the start of a consumer gets a signal that aborts when its call runs out of time', async () => {
    const broker = RefusingBroker.refusing('signalled').configure({ callTimeoutMs: 20 }).attach();
    await broker.connect();
    broker.consumeGate = new Promise(() => undefined);
    await assert.rejects(
      broker.subscribe({
        topics: 'orders.order-created',
        purpose: 'signalled',
        handler: () => Promise.resolve(),
      }),
      BrokerTimeoutError,
    );
    const [signal] = broker.consumeSignals;
    assert.equal(signal?.aborted, true);
    assert.ok(signal.reason instanceof BrokerTimeoutError);
    broker.consumeGate = undefined;
    await broker.close();
  });
});

describe('the consumers in the health check', () => {
  test('[broker-t301] the check lists the consumers with their lag; one whose loop ended makes it DOWN', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const broker = BrokerMemory.create('events').configure({}).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      const sub = await broker.subscribe({
        topics: 'stocks.stock-counted',
        purpose: 'counter',
        handler: () => Promise.resolve(),
      });
      await broker.publish('stocks.stock-counted', { data: 1 });
      await broker.drain();
      const check = infra.checks.get('broker-events');
      assert.equal(check?.critical, false);
      // The listeners of the tests before run on this broker too; this one is looked at.
      const read = async (): Promise<{ status: string; mine: unknown[] }> => {
        const result = (await check.check(new AbortController().signal)) as {
          status: string;
          details: { consumers: { group: string }[] };
        };
        return {
          status: result.status,
          mine: result.details.consumers.filter((c) => c.group === sub.group),
        };
      };
      testMatch.same(await read(), {
        status: 'UP',
        mine: [
          {
            group: sub.group,
            topics: ['stocks.stock-counted'],
            status: 'running',
            handling: 0,
            lag: 0,
          },
        ],
      });
      broker.$testEnd(sub.group);
      // A message after the end is not taken: the consumer is down, nothing reads its lag.
      await broker.publish('stocks.stock-counted', { data: 2 });
      testMatch.same(await read(), {
        status: 'DOWN',
        mine: [{ group: sub.group, topics: ['stocks.stock-counted'], status: 'down', handling: 0 }],
      });
      await sub.stop();
      testMatch.like(await read(), { status: 'UP', mine: [] });
    } finally {
      await host.close();
    }
  });

  test('[broker-t407] a lag that cannot be read is left out of the check, never a failure', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const broker = BrokerMemory.create('events').configure({}).attach();
    const inner = broker as unknown as {
      consume(options: unknown): Promise<object>;
    };
    const consume = inner.consume.bind(broker);
    vi.spyOn(inner, 'consume').mockImplementation(async (options) => ({
      ...(await consume(options)),
      lag: () => Promise.reject(new Error('the lag cannot be read')),
    }));
    const host = new BrokerHost();
    await host.connect();
    try {
      const sub = await broker.subscribe({
        topics: 'stocks.stock-lagged',
        purpose: 'lagless',
        handler: () => Promise.resolve(),
      });
      const result = (await infra.checks
        .get('broker-events')
        ?.check(new AbortController().signal)) as {
        status: string;
        details: { consumers: { group: string }[] };
      };
      assert.equal(result.status, 'UP');
      testMatch.same(
        result.details.consumers.filter((c) => c.group === sub.group),
        [
          {
            group: sub.group,
            topics: ['stocks.stock-lagged'],
            status: 'running',
            handling: 0,
          },
        ],
      );
      await sub.stop();
    } finally {
      await host.close();
    }
  });

  test('[broker-t302] the lag read at a check goes to broker_consumer_lag_messages by the group without its instance', async () => {
    const infra = testTool.infra();
    const broker = BrokerMemory.create('lagging').configure({}).attach();
    await broker.connect();
    let release: () => void = () => undefined;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const sub = await broker.subscribe({
      topics: 'stocks.stock-moved',
      purpose: 'mover',
      isBroadcast: true,
      handler: () => held,
    });
    try {
      for (let i = 0; i < 3; i++) {
        await broker.publish('stocks.stock-moved', { data: i });
      }
      testMatch.like(await broker.consumers(), [{ group: sub.group, lag: 3, handling: 1 }]);
      release();
      await broker.drain();
      testMatch.like(await broker.consumers(), [{ lag: 0 }]);
      const group = sub.group.split('.').slice(0, 2).join('.');
      assert.notEqual(group, sub.group);
      testMatch.same(infra.metrics.get('broker_consumer_lag_messages')?.calls, [
        { op: 'inc', labels: { connection: 'lagging', group }, value: 3 },
        { op: 'dec', labels: { connection: 'lagging', group }, value: 3 },
      ]);
    } finally {
      release();
      await sub.stop();
      await broker.close();
    }
  });

  test('[broker-t418] a first read of 0 writes a sample, so the series exists', () => {
    const infra = testTool.infra();
    brokerMetrics.lag('main', 'stocks.audit', 0);
    brokerMetrics.lag('main', 'stocks.audit', 0);
    testMatch.same(infra.metrics.get('broker_consumer_lag_messages')?.calls, [
      { op: 'inc', labels: { connection: 'main', group: 'stocks.audit' }, value: 0 },
    ]);
  });
});
