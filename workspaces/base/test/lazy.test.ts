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
  brokers,
  Listener,
  listeners,
  OnEvent,
} from '@leyyo/broker';
import { BrokerMemory, type BrokerMemoryOptions } from '@leyyo/broker/testing';
import { RefusingBroker } from './fixtures/support.ts';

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
  @Field('leyyo.core.Integer') retries!: number;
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
  test('[broker-t319] a broker without listeners stays closed at start, healthy, and opens on its first publish, once for concurrent ones', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const main = RefusingBroker.refusing().configure({}).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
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
      await check.check(new AbortController().signal);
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
    const lazy = BrokerMemory.create('lazy').configure({}).attach();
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
    const events = BrokerMemory.create('events').configure({ listeners: false }).attach();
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
    const listening = BrokerMemory.create('events').configure({ listeners: true }).attach();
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
});
