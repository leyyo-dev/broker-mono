import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  Config,
  ConfigLoadError,
  config,
  connections,
  type ConnectionDirection,
  Field,
  Input,
  logger,
  Output,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  type BrokerOptions,
  BrokerHost,
  type BrokerSettings,
  BrokerSetup,
  BrokerUnavailableError,
  brokers,
  Listener,
  listeners,
  OnEvent,
} from '@leyyo/broker';
import { BrokerMemory, type BrokerMemoryOptions } from '@leyyo/broker/testing';
import { FlakyBroker, RefusingBroker } from './fixtures/support.ts';

afterEach(async () => {
  await reset();
});

/** Back to a process without brokers, connections, listeners or config. */
async function reset(): Promise<void> {
  vi.useRealTimers();
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  config.$testReset();
  await testResets.$testRun();
}

/** What the listeners of this file got, by topic. */
const got: string[] = [];

@Config('broker.test.LazyMemoryConfig', { prefix: 'BROKER_LAZY_MEMORY', onDemand: true })
class LazyMemoryConfig implements BrokerOptions {
  @Field('leyyo.core.Integer')
  retries!: number;
}

/** A memory broker that reads `BROKER_LAZY_MEMORY_*`, like a driver with a config class. */
class LazyMemory extends BrokerMemory {
  static createLazy(name?: string): BrokerSetup<LazyMemory, BrokerMemoryOptions> {
    return new BrokerSetup<LazyMemory, BrokerMemoryOptions>(
      name,
      (settings, n) => new LazyMemory(n, settings),
      LazyMemoryConfig,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerMemoryOptions, BrokerMemoryOptions>,
  ) {
    super(name, settings);
  }
}

/** A memory broker whose open waits for `gate` and takes no signal, as a library without one. */
class DeafMemory extends BrokerMemory {
  gate: Promise<void> = Promise.resolve();

  static createDeaf(name?: string): BrokerSetup<DeafMemory, BrokerMemoryOptions> {
    return new BrokerSetup<DeafMemory, BrokerMemoryOptions>(
      name,
      (settings, n) => new DeafMemory(n, settings),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerMemoryOptions, BrokerMemoryOptions>,
  ) {
    super(name, settings);
  }

  protected override async open(): Promise<void> {
    await this.gate;
    await super.open();
  }
}

/** A memory broker of a driver that only publishes. */
class SendOnlyMemory extends BrokerMemory {
  static override direction: ConnectionDirection = 'outbound';

  static createSendOnly(name?: string): BrokerSetup<SendOnlyMemory, BrokerMemoryOptions> {
    return new BrokerSetup<SendOnlyMemory, BrokerMemoryOptions>(
      name,
      (settings, n) => new SendOnlyMemory(n, settings),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerMemoryOptions, BrokerMemoryOptions>,
  ) {
    super(name, settings);
  }
}

describe('brokers opened on their first use', () => {
  test('[broker-t319] a broker without listeners stays closed at start, healthy while optional (a required one is opened by its check), and opens on its first publish, once for concurrent ones', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const main = RefusingBroker.refusing().configure({ eager: false }).optional().attach();
    const needed = BrokerMemory.create('needed').configure({ eager: false }).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      // A required idle connection is opened by its health check (the leyyo rule dsr.3.8).
      assert.equal(needed.isConnected, false);
      const neededCheck = infra.checks.get('broker-needed');
      assert.ok(neededCheck !== undefined);
      // The check resolves (UP) with what the ping gives, nothing.
      assert.equal(await neededCheck.check(new AbortController().signal), undefined);
      assert.equal(needed.isConnected, true);
      assert.equal(main.isConnected, false);
      assert.equal(connections.find('broker', 'main')?.isIdle, true);
      const check = infra.checks.get('broker-main');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { connection: 'idle' },
      });
      let release = (): void => undefined;
      main.openGate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const open = vi.spyOn(main, 'connect');
      const sends = [1, 2, 3].map((i) => main.publish('orders.order-created', { data: i }));
      release();
      await Promise.all(sends);
      assert.equal(main.isConnected, true);
      // One open of the connection: `connect` is called by its first use only.
      assert.equal(open.mock.calls.length, 1);
      assert.equal(main.native.get('orders.order-created')?.length, 3);
      assert.equal(connections.find('broker', 'main')?.isIdle, false);
      // Opened, the broker is checked as usual: its server answers the ping.
      const answers = vi.spyOn(main, 'answer');
      const after = await check.check(new AbortController().signal);
      // A check that ran and found nothing to add answers nothing: `UP`, without `idle`.
      assert.equal(after, undefined);
      assert.equal(answers.mock.calls.length, 1);
    } finally {
      await host.close();
    }
  });

  test('[broker-t320] a wrong config still stops the start of a broker that would open later', async () => {
    config.load({ sources: [testTool.source({ BROKER_LAZY_MEMORY_RETRIES: 'many' })] });
    const lazy = LazyMemory.createLazy().configure(LazyMemoryConfig).attach();
    await assert.rejects(new BrokerHost().connect(), ConfigLoadError);
    assert.equal(lazy.isConnected, false);
  });

  test('[broker-t321] a listener on a driver that only publishes is a developer error at start', async () => {
    config.load({ sources: [testTool.source()] });
    @Listener({ broker: 'events', purpose: 'audit' })
    class AuditListener {
      @OnEvent('audits.entry-written')
      @Input('string')
      @Output('undefined')
      written(data: string): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    assert.equal(AuditListener.name, 'AuditListener');
    const events = SendOnlyMemory.createSendOnly('events').configure({}).attach();
    assert.equal(events.direction, 'outbound');
    assert.equal(BrokerMemory.create('other').configure({}).attach().direction, 'mixed');
    assert.equal(
      await testTool.rejectionCodeOf(new BrokerHost().connect()),
      'leyyo.core.connections.inbound-on-outbound',
    );
    assert.equal(events.isConnected, false);
  });

  // After broker-t321: its listener stays in the registry, bound to the broker `events`.
  test('[broker-t322] a broker with a listener opens at start, so does an eager one; BROKER_EAGER wins over the broker', async () => {
    config.load({ sources: [testTool.source()] });
    const events = BrokerMemory.create('events').configure({}).attach();
    const eager = BrokerMemory.create('eager').configure({ eager: true }).attach();
    const lazy = BrokerMemory.create('lazy').configure({ eager: false }).attach();
    const host = new BrokerHost();
    await host.connect();
    testMatch.same([events.isConnected, eager.isConnected, lazy.isConnected], [true, true, false]);
    assert.equal(listeners.list().length, 1);
    await events.publish('audits.entry-written', { data: 'first' });
    await events.drain();
    testMatch.same(got, ['first']);
    await host.close();
    await reset();
    config.load({ sources: [testTool.source({ BROKER_EAGER: 'false' })] });
    const forced = BrokerMemory.create('eager').configure({ eager: true }).attach();
    const area = BrokerMemory.create('events').configure({}).attach();
    const off = new BrokerHost();
    await off.connect();
    // `events` has a listener, so it opens; `eager` gave way to BROKER_EAGER=false.
    testMatch.same([area.isConnected, forced.isConnected], [true, false]);
    await off.close();
    await reset();
    config.load({ sources: [testTool.source({ BROKER_EAGER: 'on' })] });
    BrokerMemory.create('events').configure({}).attach();
    const every = BrokerMemory.create('lazy').configure({ eager: false }).attach();
    const on = new BrokerHost();
    await on.connect();
    assert.equal(every.isConnected, true);
    await on.close();
  });

  // After broker-t322: the listener of broker-t321 is still bound to the broker `events`.
  test('[broker-t323] held-back listeners do not start at start, are logged once and wait in the health check until listeners.start; BROKER_LISTENERS=off wins', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const lines = logger.$testCapture();
    const events = BrokerMemory.create('events')
      .configure({ listeners: false, eager: false })
      .optional()
      .attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      assert.equal(events.isConnected, false);
      assert.equal(listeners.list().length, 0);
      testMatch.same(listeners.held(), ['AuditListener']);
      testMatch.same(listeners.held('other'), []);
      const held = lines.filter((l) => l.message.startsWith('listeners held back'));
      assert.equal(held.length, 1);
      const [line] = held;
      assert.ok(line !== undefined);
      assert.equal(line.level, 'info');
      testMatch.like(line.fields, { broker: 'events', listeners: ['AuditListener'] });
      const check = infra.checks.get('broker-events');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { connection: 'idle', held: ['AuditListener'] },
      });
      await listeners.start('events');
      assert.equal(events.isConnected, true);
      assert.equal(listeners.list().length, 1);
      testMatch.same(listeners.held(), []);
      assert.equal(connections.find('broker', 'events')?.hasInbound, true);
      await events.publish('audits.entry-written', { data: 'held' });
      await events.drain();
      testMatch.same(got.at(-1), 'held');
    } finally {
      await host.close();
    }
    await reset();
    // BROKER_LISTENERS=off holds the listeners of every broker back, over the broker setting.
    config.load({ sources: [testTool.source({ BROKER_LISTENERS: 'off' })] });
    const area = testTool.infra();
    const listening = BrokerMemory.create('events')
      .configure({ listeners: true, eager: false })
      .attach();
    const offHost = new BrokerHost();
    await offHost.connect();
    try {
      assert.equal(listening.isConnected, false);
      testMatch.same(listeners.held('events'), ['AuditListener']);
      // Opened by a publish, the broker is checked as usual; the held listener is in the details.
      await listening.publish('audits.entry-written', { data: 'sent' });
      const check = area.checks.get('broker-events');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { held: ['AuditListener'] },
      });
      await listeners.start();
      assert.equal(listeners.list().length, 1);
    } finally {
      await offHost.close();
    }
  });

  test('[broker-t330] a lazy broker opens on its first subscribe, ensureTopics and replay too', async () => {
    config.load({ sources: [testTool.source()] });
    const reader = BrokerMemory.create('reader').configure({ eager: false }).attach();
    const setup = BrokerMemory.create('setup').configure({ eager: false }).attach();
    const replayer = BrokerMemory.create('replayer').configure({ eager: false }).attach();
    // The listener of broker-t321 is still bound to the broker `events`.
    BrokerMemory.create('events').configure({}).attach();
    const opens = [reader, setup, replayer].map((b) => vi.spyOn(b, 'connect'));
    const host = new BrokerHost();
    await host.connect();
    try {
      testMatch.same(
        [reader.isConnected, setup.isConnected, replayer.isConnected],
        [false, false, false],
      );
      const read: unknown[] = [];
      const subscription = await reader.subscribe({
        topics: 'orders.order-read',
        purpose: 'billing',
        handler: (m) => {
          read.push(m.data);
          return Promise.resolve();
        },
      });
      assert.equal(reader.isConnected, true);
      await reader.publish('orders.order-read', { data: 1 });
      await reader.drain();
      testMatch.same(read, [1]);
      await subscription.stop();
      await setup.ensureTopics(['orders.order-set']);
      assert.equal(setup.isConnected, true);
      assert.ok(setup.native.has('orders.order-set'));
      testMatch.same(await replayer.replay('orders.order-replayed', { idleMs: 20 }), {
        topic: 'orders.order-replayed',
        moved: 0,
      });
      assert.equal(replayer.isConnected, true);
      // Each one opened once, by its first use.
      testMatch.same(
        opens.map((o) => o.mock.calls.length),
        [1, 1, 1],
      );
      testMatch.same(
        ['reader', 'setup', 'replayer'].map((n) => connections.find('broker', n)?.isIdle),
        [false, false, false],
      );
    } finally {
      await host.close();
    }
  });

  test('[broker-t331] a required broker whose first open fails fails the call as unavailable; its next use opens it again', async () => {
    config.load({ sources: [testTool.source()] });
    const main = FlakyBroker.flaky().configure({ eager: false }).attach();
    // The listener of broker-t321 is still bound to the broker `events`.
    BrokerMemory.create('events').configure({}).attach();
    const open = vi.spyOn(main, 'connect');
    const host = new BrokerHost();
    await host.connect();
    try {
      assert.equal(main.isConnected, false);
      main.failOpen = new Error('connection refused');
      await assert.rejects(
        main.publish('orders.order-created', { data: 1 }),
        BrokerUnavailableError,
      );
      assert.equal(main.isConnected, false);
      // A required broker is not failed at once: its next use reaches the server again.
      await assert.rejects(main.ensureTopics(['orders.order-created']), BrokerUnavailableError);
      assert.equal(open.mock.calls.length, 2);
      main.failOpen = undefined;
      await main.publish('orders.order-created', { data: 2 });
      assert.equal(main.isConnected, true);
      assert.equal(open.mock.calls.length, 3);
      assert.equal(connections.find('broker', 'main')?.isUp, true);
      // Only the second publish reached the server.
      assert.equal(main.native.get('orders.order-created')?.length, 1);
    } finally {
      await host.close();
    }
  });

  test('[broker-t332] an optional broker whose first open fails is marked down, fails at once and is opened again in the background', async () => {
    config.load({ sources: [testTool.source()] });
    vi.useFakeTimers();
    const events = FlakyBroker.flaky('audit').configure({ eager: false }).optional().attach();
    // The listener of broker-t321 is still bound to the broker `events`.
    BrokerMemory.create('events').configure({}).attach();
    const open = vi.spyOn(events, 'connect');
    const host = new BrokerHost();
    await host.connect();
    try {
      assert.equal(events.isConnected, false);
      assert.equal(connections.find('broker', 'audit')?.isIdle, true);
      events.failOpen = new Error('connection refused');
      await assert.rejects(
        events.publish('audits.entry-written', { data: 1 }),
        BrokerUnavailableError,
      );
      const connection = connections.find('broker', 'audit');
      assert.equal(connection?.isUp, false);
      // Known to be down: the next use fails at once, without an open.
      await assert.rejects(
        events.subscribe({
          topics: 'audits.entry-written',
          purpose: 'audit',
          handler: () => Promise.resolve(),
        }),
        BrokerUnavailableError,
      );
      assert.equal(open.mock.calls.length, 1);
      events.failOpen = undefined;
      await vi.advanceTimersByTimeAsync(1000);
      assert.equal(connection.isUp, true);
      assert.equal(events.isConnected, true);
      await events.publish('audits.entry-written', { data: 2 });
      assert.equal(events.native.get('audits.entry-written')?.length, 1);
    } finally {
      await host.close();
    }
  });

  test('[broker-t333] a memory connection opens at start, so its native reads at once; eager: false or BROKER_EAGER=false leave it for its first use', async () => {
    config.load({ sources: [testTool.source()] });
    const memory = BrokerMemory.create('memory').configure({}).attach();
    const lazy = BrokerMemory.create('lazy').configure({ eager: false }).attach();
    // The listener of broker-t321 is still bound to the broker `events`.
    BrokerMemory.create('events').configure({}).attach();
    assert.equal(memory.$leyyo.isEager(), true);
    assert.equal(lazy.$leyyo.isEager(), false);
    const host = new BrokerHost();
    await host.connect();
    try {
      assert.equal(memory.isConnected, true);
      assert.equal(connections.find('broker', 'memory')?.isIdle, false);
      assert.equal(memory.native.size, 0);
      assert.equal(lazy.isConnected, false);
    } finally {
      await host.close();
    }
    await reset();

    // The area's key still wins over the default of the memory driver.
    config.load({ sources: [testTool.source({ BROKER_EAGER: 'false' })] });
    const held = BrokerMemory.create('held').configure({}).attach();
    assert.equal(held.$leyyo.isEager(), false);
  });

  test('[broker-t334] the native store of a memory broker is a developer error while it is not open, before the first open and after the close', async () => {
    config.load({ sources: [testTool.source()] });
    const lazy = BrokerMemory.create('lazy').configure({ eager: false }).attach();
    BrokerMemory.create('events').configure({}).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      assert.equal(lazy.isConnected, false);
      assert.equal(
        testTool.codeOf(() => lazy.native),
        'leyyo.broker.not-open',
      );
      await lazy.publish('orders.order-created', { data: 1 });
      assert.equal(lazy.native.get('orders.order-created')?.length, 1);
    } finally {
      await host.close();
    }
    assert.equal(
      testTool.codeOf(() => lazy.native),
      'leyyo.broker.not-open',
    );
  });
  test('[broker-t371] a stop closes only the brokers that opened; one never opened stays closed and fails its calls after the stop', async () => {
    config.load({ sources: [testTool.source()] });
    const closed: string[] = [];
    brokers.hook({
      closed: (e) => {
        closed.push(e.name);
      },
    });
    const used = BrokerMemory.create('used').configure({ eager: false }).attach();
    const unused = BrokerMemory.create('unused').configure({ eager: false }).attach();
    // The listener of broker-t321 is still bound to the broker `events`.
    BrokerMemory.create('events').configure({ eager: false }).attach();
    const opens = [used, unused].map((b) => vi.spyOn(b, 'connect'));
    const host = new BrokerHost();
    await host.connect();
    await used.publish('orders.order-created', { data: 1 });
    await host.close();
    await testTool.settle();
    // `events` opened at start for its listener; `unused` never opened, so it tells no close.
    testMatch.same(closed.sort(), ['events', 'used']);
    testMatch.same([used.isConnected, unused.isConnected], [false, false]);
    // After the stop a broker never opens again, opened before or not.
    await assert.rejects(
      unused.publish('orders.order-created', { data: 2 }),
      BrokerUnavailableError,
    );
    await assert.rejects(used.publish('orders.order-created', { data: 3 }), BrokerUnavailableError);
    testMatch.same(
      opens.map((o) => o.mock.calls.length),
      [1, 0],
    );
  });

  test('[broker-t372] a broker opened on its first use is checked like an eager one: a server cut off after it opened makes its check fail', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const main = FlakyBroker.flaky().configure({ eager: false }).optional().attach();
    // The listener of broker-t321 is still bound to the broker `events`.
    BrokerMemory.create('events').configure({}).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      const check = infra.checks.get('broker-main');
      assert.ok(check !== undefined);
      // Never opened: UP without asking the server, cut off or not.
      main.isDropped = true;
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { connection: 'idle' },
      });
      main.isDropped = false;
      await main.publish('orders.order-created', { data: 1 });
      const after = await check.check(new AbortController().signal);
      // A check that ran and found nothing to add answers nothing: `UP`, without `idle`.
      assert.equal(after, undefined);
      main.isDropped = true;
      await assert.rejects(check.check(new AbortController().signal), BrokerUnavailableError);
    } finally {
      await host.close();
    }
  });

  test('[broker-t373] a held listener started while its lazy optional broker is down waits, and the restore of the connection subscribes it once the broker is back', async () => {
    config.load({ sources: [testTool.source()] });
    vi.useFakeTimers();
    const events = FlakyBroker.flaky('events')
      .configure({ listeners: false, eager: false })
      .optional()
      .attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      assert.equal(events.isConnected, false);
      testMatch.same(listeners.held('events'), ['AuditListener']);
      events.failOpen = new Error('connection refused');
      await listeners.start('events');
      // The broker is down: the listener waits for it instead of failing the start.
      assert.equal(connections.find('broker', 'events')?.isUp, false);
      testMatch.same(listeners.waiting('events'), ['AuditListener']);
      testMatch.same(listeners.held('events'), []);
      events.failOpen = undefined;
      await vi.advanceTimersByTimeAsync(1000);
      assert.equal(events.isConnected, true);
      testMatch.same(listeners.waiting('events'), []);
      assert.equal(listeners.list().length, 1);
      await events.publish('audits.entry-written', { data: 'restored' });
      await events.drain();
      testMatch.same(got.at(-1), 'restored');
    } finally {
      await host.close();
    }
  });
});

describe('the signal of connect', () => {
  test('[broker-t453] a driver gets the signal of connect: an aborted open fails and opens nothing', async () => {
    config.load({ sources: [testTool.source()] });
    const broker = RefusingBroker.refusing('signalled').configure({}).attach();
    let release = (): void => undefined;
    broker.openGate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const controller = new AbortController();
    const connecting = broker.connect(controller.signal);
    controller.abort(new BrokerUnavailableError({ connection: 'signalled', op: 'connect' }));
    release();
    await assert.rejects(connecting, BrokerUnavailableError);
    assert.equal(broker.isConnected, false);
  });

  test('[broker-t454] a library without a signal opens anyway: the connection is closed, and the next connect opens anew', async () => {
    config.load({ sources: [testTool.source()] });
    const broker = DeafMemory.createDeaf('deaf').configure({}).attach();
    let release = (): void => undefined;
    broker.gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const controller = new AbortController();
    const connecting = broker.connect(controller.signal);
    controller.abort(new BrokerUnavailableError({ connection: 'deaf', op: 'connect' }));
    release();
    await assert.rejects(connecting, BrokerUnavailableError);
    assert.equal(broker.isConnected, false);
    await broker.connect();
    assert.equal(broker.isConnected, true);
    await broker.close();
  });
});
