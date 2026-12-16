import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  catalog,
  config,
  connections,
  correlation,
  defineUnit,
  developerWarnings,
  Fqn,
  Input,
  Lazy,
  lazyRecords,
  logger,
  Output,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerHost,
  brokers,
  BrokerUnavailableError,
  cloudEventsHttp,
  Listener,
  listeners,
  OnEvent,
  type WireMessage,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { FlakyBroker } from './fixtures/support.ts';

afterEach(async () => {
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  config.$testReset();
  catalog.$testReset();
  developerWarnings.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** What the listeners of this file got: `<data>:<correlation id>`. */
const got: string[] = [];

/** A message as a host builds it from a platform's. */
const wire = (data: unknown, more: Partial<WireMessage> = {}): WireMessage => ({
  value: JSON.stringify(data),
  headers: {},
  ...more,
});

@Listener({ purpose: 'push-orders' })
class PushOrderListener {
  @OnEvent('orders.push-created')
  @Input('string')
  @Output('undefined')
  created(data: string): Promise<void> {
    got.push(`${data}:${asl.correlationId ?? ''}`);
    return Promise.resolve();
  }
}

/** How many times each data was tried by `PushFlakyListener`. */
const tries = new Map<string, number>();

@Listener({ purpose: 'push-flaky', retries: 2, retryDelayMs: 20, retryMaxDelayMs: 1000 })
class PushFlakyListener {
  @OnEvent('orders.push-flaky')
  @Input('string')
  @Output('undefined')
  run(data: string): Promise<void> {
    const count = (tries.get(data) ?? 0) + 1;
    tries.set(data, count);
    // `fail…` always fails, `once…` only its first try.
    if (data.startsWith('fail') || (data.startsWith('once') && count === 1)) {
      return Promise.reject(new Error('down'));
    }
    return Promise.resolve();
  }
}

@Listener({ purpose: 'push-audit' })
class PushAuditListener {
  @OnEvent('orders.push-flaky')
  @Input('string')
  @Output('undefined')
  audit(data: string): Promise<void> {
    got.push(`audit ${data}`);
    return Promise.resolve();
  }
}

/** The listener classes of this file, mounted by the host of each test. */
const PUSHED = [PushOrderListener, PushFlakyListener, PushAuditListener];

describe('push delivery', () => {
  test('[broker-t422] Broker push does not invoke the handler before activation', async () => {
    const connection = BrokerMemory.create().configure({}).attach();
    const activation = Promise.withResolvers<boolean>();
    let handled = 0;
    const subscription = await connection.subscribe({
      topics: 'orders.push-created',
      purpose: 'activation',
      mode: 'push',
      activationOutcome: activation.promise,
      handler: () => {
        handled++;
        return Promise.resolve();
      },
    });
    const deliver = () => subscription.deliver('orders.push-created', [wire(1)]);
    try {
      assert.equal((await deliver())[0]?.isAcked, false);
      assert.equal(handled, 0);
      activation.resolve(true);
      await activation.promise;
      assert.equal((await deliver())[0]?.isAcked, true);
      assert.equal(handled, 1);
    } finally {
      activation.resolve(false);
      await subscription.stop();
    }
  });

  test('[broker-t357] a pushed listener opens nothing at start; its messages run in their context and are acknowledged, bad data and data that breaks the input go to the dead letters, and wrong deliveries are refused', async () => {
    config.load({ sources: [testTool.source()] });
    listeners.useMode('push');
    assert.equal(listeners.mode, 'push');
    const main = BrokerMemory.create().configure({ eager: false }).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      // No consumer of the driver: the broker is no inbound user and stays closed.
      assert.equal(main.isConnected, false);
      assert.equal(connections.find('broker', 'main')?.hasInbound, false);
      // Every class of the container is mounted, pushed.
      assert.equal(listeners.list().length, PUSHED.length);
      const subscription = listeners.list().find((s) => s.group.endsWith('.push-orders'));
      testMatch.same(subscription?.topics, ['orders.push-created']);

      const before = got.length;
      const outcomes = await listeners.deliver({
        topic: 'orders.push-created',
        messages: [
          wire('a', { headers: { [correlation.eventHeader]: 'c-push-1' }, deliveryCount: 1 }),
          wire('b'),
          // Data that is no JSON is not tried: to the dead letters at once.
          { value: '{not json', headers: {} },
          // Data that breaks the input runs the check of a pulled message: a dead letter, unrun.
          wire({ not: 'a string' }, { deliveryCount: 1 }),
        ],
      });
      testMatch.same(outcomes, [
        { isAcked: true, result: 'ok' },
        { isAcked: true, result: 'ok' },
        { isAcked: true, result: 'dead-letter' },
        { isAcked: true, result: 'dead-letter' },
      ]);
      assert.equal(got.length, before + 2);
      // In their order, each in the context of its message: its correlation id, else a new one.
      assert.equal(got.at(-2), 'a:c-push-1');
      assert.match(got.at(-1) ?? '', /^b:.+/);
      // The dead letter opened the broker and made its topic.
      assert.equal(main.isConnected, true);
      assert.equal(main.native.get('orders.push-created.dlq')?.length, 2);

      assert.equal(
        await testTool.rejectionCodeOf(
          listeners.deliver({ topic: 'orders.push-unknown', messages: [wire('x')] }),
        ),
        'leyyo.broker.no-push-listener',
      );
      assert.equal(
        await testTool.rejectionCodeOf(
          listeners.deliver({
            topic: 'orders.push-created',
            messages: [{ value: 1, headers: {} } as unknown as WireMessage],
          }),
        ),
        'leyyo.broker.invalid-options',
      );
      assert.equal(
        await testTool.rejectionCodeOf(
          listeners.deliver({
            topic: 'orders.push-created',
            messages: [wire('x')],
            retryMode: 'later' as never,
          }),
        ),
        'leyyo.broker.invalid-options',
      );
      assert.equal(
        await testTool.rejectionCodeOf(
          subscription?.deliver('orders.push-flaky', [wire('x')]) ?? Promise.resolve(),
        ),
        'leyyo.broker.unknown-topic',
      );
      // A consumer of the driver takes no pushed message: it could be handled twice.
      const pulled = await main.subscribe({
        topics: 'orders.push-created',
        purpose: 'push-pulled',
        handler: () => Promise.resolve(),
      });
      try {
        assert.equal(
          await testTool.rejectionCodeOf(pulled.deliver('orders.push-created', [wire('x')])),
          'leyyo.broker.not-push',
        );
      } finally {
        await pulled.stop();
      }
      // A broadcast is never pushed.
      assert.equal(
        await testTool.rejectionCodeOf(
          main.subscribe({
            topics: 'orders.push-created',
            purpose: 'push-broadcast',
            mode: 'push',
            isBroadcast: true,
            handler: () => Promise.resolve(),
          }),
        ),
        'leyyo.broker.invalid-options',
      );
      assert.equal(
        await testTool.rejectionCodeOf(() =>
          Promise.resolve().then(() => {
            listeners.useMode('later' as never);
          }),
        ),
        'leyyo.broker.invalid-options',
      );
    } finally {
      await host.close();
    }
  });

  test('[broker-t408] a pushed listener is never held back and never waits for an optional broker that is down: subscribing it calls nothing of its broker', async () => {
    config.load({ sources: [testTool.source()] });
    listeners.useMode('push');
    const main = FlakyBroker.flaky()
      .configure({ eager: false, listeners: false })
      .optional()
      .attach();
    main.failOpen = new Error('connection refused');
    const open = vi.spyOn(main, 'connect');
    const host = new BrokerHost();
    await host.connect();
    try {
      testMatch.same(listeners.held(), []);
      assert.equal(listeners.list().length, PUSHED.length);
      assert.equal(open.mock.calls.length, 0);
      assert.equal(main.isConnected, false);
      const outcomes = await listeners.deliver({
        topic: 'orders.push-created',
        messages: [wire('down')],
      });
      testMatch.same(outcomes, [{ isAcked: true, result: 'ok' }]);
      assert.match(got.at(-1) ?? '', /^down:/);
      assert.equal(open.mock.calls.length, 0);
    } finally {
      await host.close();
    }
  });

  test('[broker-t358] single-try gives a failed try back with its wait until the deliveries are spent; in-process tries here; several listeners need a group; a stop gives every message back', async () => {
    config.load({ sources: [testTool.source()] });
    listeners.useMode('push');
    const main = BrokerMemory.create().configure({}).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      const flaky = listeners.list().find((s) => s.group.endsWith('.push-flaky'));
      const audit = listeners.list().find((s) => s.group.endsWith('.push-audit'));
      assert.ok(flaky !== undefined && audit !== undefined);
      // Two listeners read the topic: each has its group, which the platform pushes for.
      assert.equal(
        await testTool.rejectionCodeOf(
          listeners.deliver({ topic: 'orders.push-flaky', messages: [wire('x')] }),
        ),
        'leyyo.broker.ambiguous-listener',
      );
      const deliver = (message: WireMessage, retryMode?: 'in-process') =>
        listeners.deliver({
          topic: 'orders.push-flaky',
          group: flaky.group,
          messages: [message],
          ...(retryMode === undefined ? {} : { retryMode }),
        });

      // One try per delivery, given back with the wait the next try would have waited.
      const [first] = await deliver(wire('fail-1', { deliveryCount: 1 }));
      testMatch.like(first, { isAcked: false, retryDelayMs: 20 });
      assert.equal(first?.result, undefined);
      assert.ok(first?.error instanceof Error);
      const [second] = await deliver(wire('fail-1', { deliveryCount: 2 }));
      testMatch.like(second, { isAcked: false, retryDelayMs: 40 });
      // The platform's count spent `retries + 1` tries: to the dead letters.
      const [third] = await deliver(wire('fail-1', { deliveryCount: 3 }));
      testMatch.same(third, { isAcked: true, result: 'dead-letter' });
      assert.equal(tries.get('fail-1'), 3);
      assert.equal(main.native.get('orders.push-flaky.dlq')?.length, 1);
      const [failed] = await deliver(wire('once-1', { deliveryCount: 2 }));
      testMatch.like(failed, { isAcked: false, retryDelayMs: 40 });
      const [again] = await deliver(wire('once-1', { deliveryCount: 3 }));
      testMatch.same(again, { isAcked: true, result: 'retried' });

      // In the process: the tries run here, waiting between them.
      const [inProcess] = await deliver(wire('once-2'), 'in-process');
      testMatch.same(inProcess, { isAcked: true, result: 'retried' });
      assert.equal(tries.get('once-2'), 2);

      const [audited] = await listeners.deliver({
        topic: 'orders.push-flaky',
        group: audit.group,
        messages: [wire('y')],
      });
      assert.equal(audited?.isAcked, true);
      assert.equal(got.at(-1), 'audit y');

      // A stopped consumer gives every message back, untried.
      await flaky.stop();
      const [stopped] = await flaky.deliver('orders.push-flaky', [wire('once-3')]);
      testMatch.like(stopped, { isAcked: false });
      assert.ok(stopped?.error instanceof BrokerUnavailableError);
      assert.equal(tries.get('once-3'), undefined);
    } finally {
      await host.close();
    }
    // After the shutdown: given back to this pod's successor.
    const [late] = await listeners.deliver({
      topic: 'orders.push-flaky',
      messages: [wire('late')],
    });
    assert.ok(late?.error instanceof BrokerUnavailableError);
  });

  test('[broker-t359] lazy listeners, declared or of @Lazy(), load on their first pushed message; a class without the topic gives its message back', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    const imports = { declared: 0, recorded: 0, wrong: 0 };
    /** Defines the class of a lazy listener, as its module would when imported. */
    const define = (fqn: string, topic: string): void => {
      @Fqn(fqn)
      @Listener()
      class PushReportListener {
        @OnEvent(topic)
        @Input('string')
        @Output('undefined')
        created(data: string): Promise<void> {
          got.push(`lazy ${data}`);
          return Promise.resolve();
        }
      }
      assert.ok(PushReportListener);
    };
    /** Defines the class of a `@Lazy()` listener, which keeps its declaration. */
    const defineRecorded = (fqn: string, topic: string): void => {
      @Fqn(fqn)
      @Lazy()
      @Listener({ purpose: 'push-recorded' })
      class PushRecordedListener {
        @OnEvent(topic)
        @Input('string')
        @Output('undefined')
        created(data: string): Promise<void> {
          got.push(`lazy ${data}`);
          return Promise.resolve();
        }
      }
      assert.ok(PushRecordedListener);
    };
    defineUnit('test.push.DeclaredReportUnit', {
      entries: {
        'test.push.DeclaredReportListener': async () => {
          imports.declared++;
          await testTool.settle(5);
          if (imports.declared === 1) {
            define('test.push.DeclaredReportListener', 'reports.push-declared');
          }
        },
      },
    });
    defineUnit('test.push.WrongReportUnit', {
      entries: {
        'test.push.WrongReportListener': async () => {
          imports.wrong++;
          await testTool.settle(5);
          if (imports.wrong === 1) {
            define('test.push.WrongReportListener', 'reports.push-other');
          }
        },
      },
    });
    listeners.lazy('test.push.DeclaredReportListener', {
      topics: ['reports.push-declared'],
      purpose: 'push-declared',
    });
    listeners.lazy('test.push.WrongReportListener', {
      topics: ['reports.push-wrong'],
      purpose: 'push-wrong',
    });
    const data = {
      options: { purpose: 'push-recorded' },
      methods: [{ member: 'created', args: ['reports.push-recorded'] }],
    };
    let isRecordedDefined = false;
    lazyRecords.register({
      fqn: 'test.push.RecordedReportListener',
      kind: 'listener',
      file: 'src/recorded-report.listener.ts',
      data,
      hash: lazyRecords.hashOf('listener', data),
      load: async () => {
        imports.recorded++;
        await testTool.settle(5);
        if (!isRecordedDefined) {
          defineRecorded('test.push.RecordedReportListener', 'reports.push-recorded');
          isRecordedDefined = true;
        }
      },
    });
    listeners.useMode('push');
    const main = BrokerMemory.create().configure({ eager: false }).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      testMatch.same(imports, { declared: 0, recorded: 0, wrong: 0 });
      assert.equal(main.isConnected, false);
      const [declared, recorded] = await Promise.all([
        listeners.deliver({ topic: 'reports.push-declared', messages: [wire('d1'), wire('d2')] }),
        listeners.deliver({ topic: 'reports.push-recorded', messages: [wire('r1')] }),
      ]);
      assert.ok([...declared, ...recorded].every((o) => o.isAcked && o.result === 'ok'));
      testMatch.same(got.slice(-3).sort(), ['lazy d1', 'lazy d2', 'lazy r1']);
      testMatch.same(imports, { declared: 1, recorded: 1, wrong: 0 });
      assert.equal(lines.filter((l) => l.message === 'lazy listener loaded').length, 2);

      // Its class handles another topic: a failed try, given back while tries are left.
      const [wrong] = await listeners.deliver({
        topic: 'reports.push-wrong',
        messages: [wire('w', { deliveryCount: 1 })],
      });
      testMatch.like(wrong, { isAcked: false });
      assert.equal(typeof wrong?.retryDelayMs, 'number');
    } finally {
      await host.close();
    }
  });

  test('[broker-t470] HTTP CloudEvents in binary, structured and batch mode go to the pushed listener of their type', async () => {
    config.load({ sources: [testTool.source()] });
    listeners.useMode('push');
    BrokerMemory.create().configure({ eager: false }).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      const before = got.length;
      const binary = await cloudEventsHttp.deliver({
        headers: {
          'Ce-Id': 'e-1',
          'ce-source': '//eventarc/orders',
          'ce-type': 'orders.push-created',
          'ce-specversion': '1.0',
          'content-type': 'application/json',
        },
        body: '"bin"',
      });
      testMatch.same([binary.status, binary.events[0]?.id], [200, 'e-1']);
      const structured = await cloudEventsHttp.deliver({
        headers: { 'content-type': 'application/cloudevents+json; charset=utf-8' },
        body: JSON.stringify({
          id: 'e-2',
          source: '/grid',
          type: 'orders.push-created',
          specversion: '1.0',
          dataschema: 'https://schemas.example/orders/v2',
          data: 'str',
        }),
      });
      testMatch.same(structured.status, 200);
      const batch = await cloudEventsHttp.deliver(
        {
          headers: { 'content-type': 'application/cloudevents-batch+json' },
          body: [
            { id: 'e-3', source: '/k', type: 'x.y', specversion: '1.0', data: 'b1' },
            { id: 'e-4', source: '/k', type: 'x.z', specversion: '1.0', data: 'b2' },
          ],
        },
        { topic: 'orders.push-created' },
      );
      testMatch.same(
        batch.outcomes.map((o) => o.isAcked),
        [true, true],
      );
      // The event id is the correlation id when the request carries none.
      testMatch.same(got.slice(before), ['bin:e-1', 'str:e-2', 'b1:e-3', 'b2:e-4']);
    } finally {
      await host.close();
    }
  });

  test('[broker-t471] a request without a CloudEvent is refused', async () => {
    await assert.rejects(
      cloudEventsHttp.deliver({ headers: { 'ce-id': 'x' }, body: '1' }),
      testMatch.error({ code: 'leyyo.broker.not-cloud-event' }),
    );
    await assert.rejects(
      cloudEventsHttp.deliver({
        headers: { 'content-type': 'application/cloudevents+json' },
        body: '{not',
      }),
      testMatch.error({ code: 'leyyo.broker.not-cloud-event' }),
    );
  });
});
