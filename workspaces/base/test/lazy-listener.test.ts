import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  connections,
  defineUnit,
  Fqn,
  Input,
  lazyEntry,
  logger,
  Output,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { BrokerHost, brokers, Listener, listeners, OnEvent } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

afterEach(async () => {
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  config.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** What the lazy listeners of this file got. */
const got: string[] = [];

/** How a lazy unit's entry behaves when it is imported. */
type Define = (fqn: string, topic: string) => void;

/** Defines the listener class of a lazy listener, as its module would when imported. */
const defineListener: Define = (fqn, topic) => {
  @Fqn(fqn)
  @Listener()
  class ReportListener {
    @OnEvent(topic)
    @Input('string')
    @Output('undefined')
    created(data: string): Promise<void> {
      got.push(data);
      return Promise.resolve();
    }
  }
  return ReportListener;
};

interface LazyUnit {
  readonly fqn: string;
  readonly topic: string;
  /** How many times the unit's entry was imported. */
  imports: number;
  /** Whether its module defined the class (it evaluates once, like a module). */
  isDefined: boolean;
}

let sequence = 0;

/**
 * Defines a unit whose entry defines the listener when it is imported, counting the imports. Every
 * call gives a new FQN and topic: the catalog and the registry are global.
 */
const lazyUnit = (define: Define = defineListener): LazyUnit => {
  sequence++;
  const fqn = `test.lazy.Report${String(sequence)}Listener`;
  const topic = `reports.report${String(sequence)}-asked`;
  const unit: LazyUnit = { fqn, topic, imports: 0, isDefined: false };
  defineUnit(`test.lazy.Report${String(sequence)}Unit`, {
    entries: {
      [fqn]: async () => {
        unit.imports++;
        // A real import resolves later; the messages that come meanwhile share it.
        await testTool.settle(5);
        // A module evaluates once: a later import() finds it, as one imported before the start.
        if (!unit.isDefined) {
          define(fqn, topic);
          unit.isDefined = true;
        }
      },
    },
  });
  return unit;
};

/** The end of the group of a lazy listener without a purpose: `.report<n>`. */
const purposeOf = (unit: LazyUnit): string =>
  `.${unit.fqn
    .slice(unit.fqn.lastIndexOf('.') + 1)
    .replace(/Listener$/, '')
    .toLowerCase()}`;

describe('a lazy listener', () => {
  test('[broker-t335] subscribes at start without importing its class, which loads once on its first message', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    const unit = lazyUnit();
    const byEntry = lazyUnit();
    listeners.lazy(unit.fqn, { topics: [unit.topic], purpose: 'reports' });
    listeners.lazy(lazyEntry<object>(byEntry.fqn), { topics: [byEntry.topic] });
    const main = BrokerMemory.create().configure({ eager: false }).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      // An inbound user: the broker opened at start and both consumers run.
      assert.equal(main.isConnected, true);
      assert.equal(connections.find('broker', 'main')?.hasInbound, true);
      const groups = listeners.list().map((l) => l.group);
      assert.equal(groups.length, 2);
      // The purpose given, else the class name of the FQN in kebab-case without `Listener`.
      assert.ok(
        groups.some((g) => g.endsWith('.reports')),
        groups.join(),
      );
      assert.ok(
        groups.some((g) => g.endsWith(`.report${String(sequence)}`)),
        groups.join(),
      );
      testMatch.same([unit.imports, byEntry.imports], [0, 0]);

      await Promise.all(['a', 'b', 'c'].map((data) => main.publish(unit.topic, { data })));
      await main.drain();
      testMatch.same([...got].sort(), ['a', 'b', 'c']);
      assert.equal(unit.imports, 1);
      assert.equal(lines.filter((l) => l.message === 'lazy listener loaded').length, 1);

      await main.publish(byEntry.topic, { data: 'd' });
      await main.drain();
      assert.equal(got.at(-1), 'd');
      testMatch.same([unit.imports, byEntry.imports], [1, 1]);
    } finally {
      await host.close();
    }
  });

  test('[broker-t336] its declaration is checked where it is made, and an FQN of no unit stops the start', async () => {
    const unit = lazyUnit();
    assert.equal(
      testTool.codeOf(() => {
        listeners.lazy('not a fqn', { topics: ['orders.order-created'] });
      }),
      'leyyo.broker.invalid-listener',
    );
    assert.equal(
      testTool.codeOf(() => {
        listeners.lazy(unit.fqn, { topics: [] });
      }),
      'leyyo.broker.no-topics',
    );
    listeners.lazy(unit.fqn, { topics: [unit.topic] });
    assert.equal(
      testTool.codeOf(() => {
        listeners.lazy(unit.fqn, { topics: [unit.topic] });
      }),
      'leyyo.broker.duplicate-listener',
    );
    listeners.lazy('test.lazy.TypoListener', { topics: ['reports.typo-asked'] });

    config.load({ sources: [testTool.source()] });
    BrokerMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(new BrokerHost().connect()),
      'leyyo.broker.lazy-without-unit',
    );
    assert.equal(
      testTool.codeOf(() => {
        listeners.lazy(lazyUnit().fqn, { topics: ['reports.late-asked'] });
      }),
      'leyyo.broker.lazy-after-start',
    );
    assert.equal(unit.imports, 0);
  });

  test('[broker-t337] a load that fails sends the message through the retries to the dead letters, and the next message loads again', async () => {
    config.load({ sources: [testTool.source()] });
    let isGone = true;
    const flaky = lazyUnit((fqn, topic) => {
      if (isGone) {
        throw new Error('Cannot find module ./report.listener.ts');
      }
      defineListener(fqn, topic);
    });
    listeners.lazy(flaky.fqn, { topics: [flaky.topic], retries: 1, retryDelayMs: 0 });
    const main = BrokerMemory.create().configure({}).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      await main.publish(flaky.topic, { data: 'lost' });
      await main.drain();
      const dead = main.native.get(`${flaky.topic}.dlq`) ?? [];
      assert.equal(dead.length, 1);
      assert.equal(dead[0]?.headers['dlq-attempts'], '2');
      // Every try loaded again; the consumer kept running.
      assert.equal(flaky.imports, 2);
      assert.ok(listeners.list().some((l) => l.group.endsWith(purposeOf(flaky))));

      isGone = false;
      await main.publish(flaky.topic, { data: 'kept' });
      await main.drain();
      assert.equal(got.at(-1), 'kept');
      assert.equal(flaky.imports, 3);
    } finally {
      await host.close();
    }
  });

  test('[broker-t338] a class that is no listener, handles other topics or declares options fails its messages; one imported early is not mounted eagerly', async () => {
    config.load({ sources: [testTool.source()] });
    const noListener = lazyUnit((fqn) => {
      @Fqn(fqn)
      class ReportBuilder {}
      return ReportBuilder;
    });
    const otherTopic = lazyUnit((fqn) => {
      defineListener(fqn, 'reports.other-asked');
    });
    const declaring = lazyUnit((fqn, topic) => {
      @Fqn(fqn)
      @Listener({ purpose: 'declared' })
      class DeclaringListener {
        @OnEvent(topic)
        @Input('string')
        @Output('undefined')
        created(): Promise<void> {
          return Promise.resolve();
        }
      }
      return DeclaringListener;
    });
    const early = lazyUnit();
    for (const unit of [noListener, otherTopic, declaring, early]) {
      listeners.lazy(unit.fqn, { topics: [unit.topic], retries: 0, retryDelayMs: 0 });
    }
    // Imported before the start by other code: the lazy declaration still holds.
    defineListener(early.fqn, early.topic);
    early.isDefined = true;
    const main = BrokerMemory.create().configure({}).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      // The classes loaded by earlier tests stay in the registry and mount as decorated ones;
      // the early class is mounted once, as the lazy listener it is declared as.
      const groups = listeners.list().map((l) => l.group);
      for (const unit of [noListener, otherTopic, declaring, early]) {
        assert.equal(groups.filter((g) => g.endsWith(purposeOf(unit))).length, 1, unit.fqn);
      }
      for (const unit of [noListener, otherTopic, declaring]) {
        await main.publish(unit.topic, { data: 'x' });
      }
      await main.drain();
      for (const unit of [noListener, otherTopic, declaring]) {
        assert.equal(main.native.get(`${unit.topic}.dlq`)?.length, 1, unit.fqn);
      }
      await main.publish(early.topic, { data: 'early' });
      await main.drain();
      assert.equal(got.at(-1), 'early');
    } finally {
      await host.close();
    }

    // A class with options on @Listener, imported before the start, stops it.
    await listeners.stop();
    connections.$testReset();
    listeners.$testReset();
    brokers.$testReset();
    listeners.lazy(declaring.fqn, { topics: [declaring.topic] });
    BrokerMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(new BrokerHost().connect()),
      'leyyo.broker.lazy-declared-twice',
    );
  });
});
