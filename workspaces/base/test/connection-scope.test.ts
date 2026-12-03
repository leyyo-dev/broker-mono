import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { Config, config, connections, Field, Input, Output, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerConnectionScopeItems,
  BrokerHost,
  BrokerSetup,
  brokers,
  Listener,
  listeners,
  OnEvent,
  type BrokerConnectionScope,
  type BrokerSettings,
} from '@leyyo/broker';
import { BrokerMemory, type BrokerMemoryOptions } from '@leyyo/broker/testing';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

afterEach(async () => {
  await reset();
});

/** Back to a process without brokers, connections, listeners or config. */
async function reset(): Promise<void> {
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  config.$testReset();
  await testResets.$testRun();
}

@Config('broker.test.ScopedMemoryConfig', { prefix: 'BROKER_SCOPED_MEMORY', onDemand: true })
class ScopedMemoryConfig implements BrokerMemoryOptions {
  @Field('boolean')
  eager!: boolean;
}

/**
 * A memory broker with a config whose options ask for a client per request, as a driver that turns
 * its config's values (`toOptions`) might.
 */
class ScopedMemory extends BrokerMemory {
  static scoped(name?: string): BrokerSetup<ScopedMemory, BrokerMemoryOptions, ScopedMemoryConfig> {
    return new BrokerSetup<ScopedMemory, BrokerMemoryOptions, ScopedMemoryConfig>(
      name,
      (settings, n) => new ScopedMemory(n, settings),
      ScopedMemoryConfig,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerMemoryOptions, ScopedMemoryConfig>,
  ) {
    super(name, settings);
  }

  protected override toOptions(values: ScopedMemoryConfig): BrokerMemoryOptions {
    return { eager: values.eager, connectionScope: 'request' };
  }
}

/** A memory broker with a config whose driver runs per request, as an edge driver would. */
class ScopedEdgeMemory extends ScopedMemory {
  static scopedEdge(
    name?: string,
  ): BrokerSetup<ScopedEdgeMemory, BrokerMemoryOptions, ScopedMemoryConfig> {
    return new BrokerSetup<ScopedEdgeMemory, BrokerMemoryOptions, ScopedMemoryConfig>(
      name,
      (settings, n) => new ScopedEdgeMemory(n, settings),
      ScopedMemoryConfig,
    );
  }

  protected override get connectionScopes(): readonly BrokerConnectionScope[] {
    return ['process', 'request'];
  }
}

/** A memory broker that opens a client per request, as an edge driver would. */
class EdgeMemory extends BrokerMemory {
  static edge(name?: string): BrokerSetup<EdgeMemory, BrokerMemoryOptions> {
    return new BrokerSetup<EdgeMemory, BrokerMemoryOptions>(
      name,
      (settings, n) => new EdgeMemory(n, settings),
      undefined,
    );
  }

  protected override get connectionScopes(): readonly BrokerConnectionScope[] {
    return ['process', 'request'];
  }
}

describe('connection scope', () => {
  test('[broker-t361] a connection runs for the process; a driver without request refuses it at attach, or at start from a config; the lazy open stays', async () => {
    config.load({ sources: [testTool.source()] });
    const main = BrokerMemory.create('main').configure({}).attach();
    const given = BrokerMemory.create('given')
      .configure({ connectionScope: 'process', eager: false })
      .attach();
    assert.equal(main.connectionScope, 'process');
    assert.equal(given.connectionScope, 'process');
    // The scope does not change when a connection opens (dsr.3.8): read at start, opened on use.
    const host = new BrokerHost();
    await host.connect();
    assert.equal(main.isConnected, true);
    assert.equal(given.isConnected, false);
    await given.publish('orders.order-created', { data: 1 });
    assert.equal(given.isConnected, true);
    await host.close();
    assert.equal(
      testTool.codeOf(() =>
        BrokerMemory.create('edge').configure({ connectionScope: 'request' }).attach(),
      ),
      'leyyo.broker.unsupported-scope',
    );

    await reset();
    ScopedMemory.scoped().configure(ScopedMemoryConfig).attach();
    config.load({ sources: [testTool.source({ BROKER_SCOPED_MEMORY_EAGER: 'false' })] });
    assert.equal(
      await testTool.rejectionCodeOf(new BrokerHost().connect()),
      'leyyo.broker.unsupported-scope',
    );
  });

  test('[broker-t362] a driver that runs per request takes the request scope, never eager (not even by default) nor under a listener or a pulling subscribe; every scope has a text', async () => {
    config.load({ sources: [testTool.source()] });
    const edge = EdgeMemory.edge('edge')
      .configure({ connectionScope: 'request', eager: false })
      .attach();
    assert.equal(edge.connectionScope, 'request');
    const host = new BrokerHost();
    await host.connect();
    assert.equal(edge.isConnected, false);
    await edge.publish('orders.order-created', { data: 1 });
    assert.equal(edge.isConnected, true);
    await host.close();

    const texts = (en as Record<string, Record<string, string> | undefined>)[
      'leyyo.broker.BrokerConnectionScope'
    ];
    testMatch.same(Object.keys(texts ?? {}).sort(), [...BrokerConnectionScopeItems].sort());

    // Eager with request: refused at attach, and at start from the driver's key or BROKER_EAGER.
    await reset();
    assert.equal(
      testTool.codeOf(() =>
        EdgeMemory.edge('edge').configure({ connectionScope: 'request', eager: true }).attach(),
      ),
      'leyyo.broker.eager-request',
    );
    await reset();
    ScopedEdgeMemory.scopedEdge().configure(ScopedMemoryConfig).attach();
    config.load({ sources: [testTool.source({ BROKER_SCOPED_MEMORY_EAGER: 'true' })] });
    assert.equal(
      await testTool.rejectionCodeOf(new BrokerHost().connect()),
      'leyyo.broker.eager-request',
    );
    await reset();
    EdgeMemory.edge('edge').configure({ connectionScope: 'request' }).attach();
    config.load({ sources: [testTool.source({ BROKER_EAGER: 'true' })] });
    assert.equal(
      await testTool.rejectionCodeOf(new BrokerHost().connect()),
      'leyyo.broker.eager-request',
    );

    // The driver's default eagerness (on for the memory driver) is ignored under request: the
    // connection never opens at start.
    await reset();
    config.load({ sources: [testTool.source()] });
    const lazy = EdgeMemory.edge('edge').configure({ connectionScope: 'request' }).attach();
    const lazyHost = new BrokerHost();
    await lazyHost.connect();
    assert.equal(lazy.isConnected, false);
    // Subscribing on it directly in pull mode is refused like the listener pool; push mode never
    // pulls, so it stays.
    const handler = (): Promise<void> => Promise.resolve();
    assert.equal(
      await testTool.rejectionCodeOf(
        lazy.subscribe({ topics: 'orders.order-created', purpose: 'billing', handler }),
      ),
      'leyyo.broker.request-inbound',
    );
    const pushed = await lazy.subscribe({
      topics: 'orders.order-created',
      purpose: 'billing',
      mode: 'push',
      handler,
    });
    await pushed.stop();
    await lazyHost.close();

    // A listener on a broker of the request scope: refused at start. Last: the class stays
    // registered.
    await reset();
    config.load({ sources: [testTool.source()] });
    EdgeMemory.edge('edge').configure({ connectionScope: 'request', eager: false }).attach();
    @Listener({ broker: 'edge', purpose: 'audit' })
    class EdgeListener {
      @OnEvent('audits.entry-written')
      @Input('number')
      @Output('undefined')
      written(): Promise<void> {
        return Promise.resolve();
      }
    }
    assert.equal(
      await testTool.rejectionCodeOf(new BrokerHost().connect()),
      'leyyo.broker.request-inbound',
    );
    assert.equal(EdgeListener.name, 'EdgeListener');
  });
});
