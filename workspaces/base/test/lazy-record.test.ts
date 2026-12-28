import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  catalog,
  config,
  connections,
  developerWarnings,
  Fqn,
  Input,
  Lazy,
  lazyRecords,
  logger,
  Output,
  testResets,
  type AnyClass,
  type LazyRecord,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerHost,
  brokers,
  Listener,
  listeners,
  OnEvent,
  type ListenerOptions,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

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

/** What the recorded listeners of this file got. */
const got: string[] = [];

/** The declaration of a listener class: the options of `@Listener` and its one topic. */
interface Declaration {
  readonly options: ListenerOptions;
  readonly topic: string;
}

/** Defines the class of a `@Lazy()` listener under an FQN, as its module would when imported. */
const defineListener = (fqn: string, { options, topic }: Declaration): AnyClass => {
  @Fqn(fqn)
  @Lazy()
  @Listener(options)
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

/** The `data` of a listener's record, as `leyyo extract` writes it. */
const dataOf = ({ options, topic }: Declaration): LazyRecord['data'] => ({
  options,
  methods: [{ member: 'created', args: [topic] }],
});

interface RecordedListener {
  readonly fqn: string;
  readonly topic: string;
  /** How many times its file was imported. */
  loads: number;
}

let sequence = 0;

/**
 * Registers the record of a `@Lazy()` listener, as `src/leyyo/gen/lazy.ts` does: `recorded` is what
 * `leyyo extract` read from the class, `declared` what the class declares when it is imported (they
 * differ for a stale record). Every call gives a new FQN and topic: the catalog and the registry
 * are global.
 */
const recordedListener = (
  recorded: (topic: string) => Declaration,
  declared: (topic: string) => Declaration = recorded,
): RecordedListener => {
  sequence++;
  const fqn = `test.lazy-record.Report${String(sequence)}Listener`;
  const topic = `reports.report${String(sequence)}-asked`;
  const listener: RecordedListener = { fqn, topic, loads: 0 };
  let isDefined = false;
  const data = dataOf(recorded(topic));
  lazyRecords.register({
    fqn,
    kind: 'listener',
    file: `src/report-${String(sequence)}.listener.ts`,
    data,
    hash: lazyRecords.hashOf('listener', data),
    load: async () => {
      listener.loads++;
      await testTool.settle(5);
      // A module evaluates once.
      if (!isDefined) {
        defineListener(fqn, declared(topic));
        isDefined = true;
      }
    },
  });
  return listener;
};

/** The stale-record warnings about the FQN among the captured lines. */
const staleOf = (lines: ReturnType<typeof logger.$testCapture>, fqn: string): number =>
  lines.filter(
    (l) => l.error?.code === 'leyyo.core.lazy.stale.record' && l.error.params?.['fqn'] === fqn,
  ).length;

describe('a listener of @Lazy()', () => {
  test('[broker-t344] subscribes from its record at start with the options of its class, and its file loads once on its first message', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    const listener = recordedListener((topic) => ({ options: { purpose: 'reports' }, topic }));
    const main = BrokerMemory.create().configure({ eager: false }).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      assert.equal(main.isConnected, true);
      assert.equal(connections.find('broker', 'main')?.hasInbound, true);
      const groups = listeners.list().map((l) => l.group);
      assert.equal(groups.filter((g) => g.endsWith('.reports')).length, 1, groups.join());
      assert.equal(listener.loads, 0);

      await Promise.all(['a', 'b', 'c'].map((data) => main.publish(listener.topic, { data })));
      await main.drain();
      testMatch.same(got.slice(-3).sort(), ['a', 'b', 'c']);
      assert.equal(listener.loads, 1);
      assert.equal(lines.filter((l) => l.message === 'lazy listener loaded').length, 1);
      // The class declares what its record holds: no second source, no warning.
      assert.equal(staleOf(lines, listener.fqn), 0);
    } finally {
      await host.close();
    }
  });

  test('[broker-t345] a stale record warns at the first load and fails a topic its class no longer handles; a class loaded at start is mounted eagerly and compared', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    // `leyyo extract` was not run after the topic of the class changed.
    const stale = recordedListener(
      (topic) => ({ options: { retries: 0, retryDelayMs: 0 }, topic }),
      () => ({ options: { retries: 0, retryDelayMs: 0 }, topic: 'reports.other-asked' }),
    );
    const main = BrokerMemory.create().configure({}).attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      await main.publish(stale.topic, { data: 'x' });
      await main.drain();
      assert.equal(stale.loads, 1);
      assert.equal(staleOf(lines, stale.fqn), 1);
      // Not acknowledged unhandled: to the dead letters, to be replayed after leyyo extract.
      assert.equal(main.native.get(`${stale.topic}.dlq`)?.length, 1);
    } finally {
      await host.close();
    }

    // Loaded at start (`LEYYO_LAZY=off`, or imported by other code): mounted from its class, with
    // the options of the class, and its record compared with it there.
    await listeners.stop();
    connections.$testReset();
    listeners.$testReset();
    brokers.$testReset();
    const loaded = recordedListener(
      (topic) => ({ options: { purpose: 'recorded' }, topic }),
      (topic) => ({ options: { purpose: 'declared' }, topic }),
    );
    await catalog.resolve(loaded.fqn);
    const second = BrokerMemory.create().configure({}).attach();
    const again = new BrokerHost();
    await again.connect();
    try {
      const groups = listeners.list().map((l) => l.group);
      assert.equal(groups.filter((g) => g.endsWith('.declared')).length, 1, groups.join());
      assert.equal(groups.filter((g) => g.endsWith('.recorded')).length, 0, groups.join());
      assert.equal(staleOf(lines, loaded.fqn), 1);
      await second.publish(loaded.topic, { data: 'eager' });
      await second.drain();
      assert.equal(got.at(-1), 'eager');
      assert.equal(loaded.loads, 1);
    } finally {
      await again.close();
    }
  });

  test('[broker-t346] a record that listeners.lazy declares too, or one without a topic, stops the start', async () => {
    config.load({ sources: [testTool.source()] });
    const twice = recordedListener((topic) => ({ options: {}, topic }));
    listeners.lazy(twice.fqn, { topics: [twice.topic] });
    BrokerMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(new BrokerHost().connect()),
      'leyyo.broker.duplicate-listener',
    );
    assert.equal(twice.loads, 0);

    await listeners.stop();
    connections.$testReset();
    listeners.$testReset();
    brokers.$testReset();
    catalog.$testReset();
    const data = { options: {}, methods: [] };
    lazyRecords.register({
      fqn: 'test.lazy-record.EmptyListener',
      kind: 'listener',
      file: 'src/empty.listener.ts',
      data,
      hash: lazyRecords.hashOf('listener', data),
      load: () => Promise.resolve(),
    });
    BrokerMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(new BrokerHost().connect()),
      'leyyo.broker.no-topics',
    );
  });
});
