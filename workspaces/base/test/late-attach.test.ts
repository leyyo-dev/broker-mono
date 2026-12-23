import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  type BaseError,
  Config,
  ConfigLoadError,
  config,
  connections,
  type DeveloperError,
  Field,
  Injectable,
  Input,
  logger,
  OnBootstrap,
  OnReady,
  Output,
  ServiceUnavailableError,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerHost,
  type BrokerOptions,
  type BrokerPayloadCheck,
  brokerPayloadChecks,
  type BrokerPublishedEvent,
  type BrokerSettings,
  BrokerSetup,
  BrokerUnavailableError,
  brokers,
  Listener,
  listeners,
  OnEvent,
  Producer,
  Publish,
  published,
} from '@leyyo/broker';
import { BrokerMemory, type BrokerMemoryOptions } from '@leyyo/broker/testing';
import { FlakyBroker, RefusingBroker } from './fixtures/support.ts';

afterEach(async () => {
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  config.$testReset();
  await testResets.$testRun();
  heard.length = 0;
  steps.bootstrap = () => undefined;
  steps.ready = () => undefined;
});

/** A broker left for its first use, as a driver of a real server is by default. */
const COLD = { eager: false };

/** What the listeners of this file got. */
const heard: string[] = [];

/** What the application's hooks of a test do; set by the test before the start. */
const steps: { bootstrap: () => Promise<void> | void; ready: () => Promise<void> | void } = {
  bootstrap: () => undefined,
  ready: () => undefined,
};

/** An application class whose bootstrap hook runs after `BrokerHost` opened the brokers. */
@Injectable()
class AppSetup {
  @OnBootstrap({ after: [BrokerHost] })
  async attach(): Promise<void> {
    await steps.bootstrap();
  }

  @OnReady({ after: [BrokerHost] })
  async use(): Promise<void> {
    await steps.ready();
  }
}

/** An application class whose bootstrap hook says it runs before `BrokerHost`. */
@Injectable()
class EarlySetup {
  @OnBootstrap({ before: [BrokerHost] })
  attach(): void {
    BrokerMemory.create('early').configure(COLD).attach();
  }
}

/** A listener of the broker `late`, which no test attaches before the host's bootstrap hook. */
@Listener({ broker: 'late', purpose: 'late-audit' })
class LateListener {
  @OnEvent('lates.entry-written')
  @Input('string')
  @Output('undefined')
  written(data: string): Promise<void> {
    heard.push(data);
    return Promise.resolve();
  }
}

/** A producer of the broker `late`. */
@Producer({ broker: 'late' })
class LateProducer {
  @Publish('lates.entry-written')
  @Input('string')
  written(data: string): Promise<void> {
    return published(data);
  }
}

@Config('broker.test.LateMemoryConfig', { prefix: 'BROKER_LATE_MEMORY', onDemand: true })
class LateMemoryConfig implements BrokerOptions {
  @Field('leyyo.core.Integer')
  retries!: number;
}

/** A memory broker that reads `BROKER_LATE_MEMORY_*`, like a driver with a config class. */
class LateMemory extends BrokerMemory {
  static createLate(name?: string): BrokerSetup<LateMemory, BrokerMemoryOptions> {
    return new BrokerSetup<LateMemory, BrokerMemoryOptions>(
      name,
      (settings, n) => new LateMemory(n, settings),
      LateMemoryConfig,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerMemoryOptions, BrokerMemoryOptions>,
  ) {
    super(name, settings);
  }
}

/** A check that records the events it is told of, or refuses them. */
class PreparedCheck implements BrokerPayloadCheck {
  readonly prepared: (readonly BrokerPublishedEvent[])[] = [];
  refuse: Error | undefined;

  prepare(events: readonly BrokerPublishedEvent[]): Promise<void> {
    this.prepared.push(events);
    return this.refuse === undefined ? Promise.resolve() : Promise.reject(this.refuse);
  }

  outgoing(): Promise<Record<string, string>> {
    return Promise.resolve({});
  }

  incoming(): Promise<void> {
    return Promise.resolve();
  }
}

function load(env: Record<string, string> = {}): void {
  config.load({ sources: [testTool.source(env, 'env')] });
}

describe('brokers attached inside a bootstrap hook (record-39)', () => {
  test('[broker-t533] a broker attached in a bootstrap hook after the host opens on its first publish, has its health check and closes at shutdown', async () => {
    const infra = testTool.infra();
    load();
    let late: BrokerMemory | undefined;
    steps.bootstrap = () => {
      late = BrokerMemory.create('late').configure(COLD).attach();
    };
    const lifecycle = testTool.lifecycle([BrokerHost, AppSetup]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(late.isConnected, false);
      assert.equal(connections.find('broker', 'late')?.isIdle, true);
      assert.ok(infra.checks.has('broker-late'));
      await late.publish('lates.entry-written', { data: 'a' });
      assert.equal(late.isConnected, true);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[broker-t534] an eager broker attached in a bootstrap hook is open before the ready hooks use it, opened once', async () => {
    load();
    let late: RefusingBroker | undefined;
    let wasOpenAtReady: boolean | undefined;
    steps.bootstrap = () => {
      late = RefusingBroker.refusing('late').configure({ eager: true }).attach();
    };
    steps.ready = async () => {
      wasOpenAtReady = late?.isConnected;
      await late?.publish('lates.entry-written', { data: 'a' });
    };
    const lifecycle = testTool.lifecycle([BrokerHost, AppSetup]);
    await lifecycle.start();
    try {
      assert.equal(wasOpenAtReady, true);
      assert.equal(late?.opensBegun, 1);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[broker-t535] an eager broker attached in a bootstrap hook that cannot open fails the start with BrokerUnavailableError', async () => {
    load({ CONNECTIONS_START_TRIES: '1' });
    steps.bootstrap = () => {
      const late = FlakyBroker.flaky('late').configure({ eager: true }).attach();
      late.failOpen = new BrokerUnavailableError({ connection: 'late', op: 'connect' });
    };
    const lifecycle = testTool.lifecycle([BrokerHost, AppSetup]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    testMatch.like(error.params, { target: 'BrokerHost', member: 'connectLate' });
    assert.ok(error.$causes[0] instanceof BrokerUnavailableError, String(error.$causes[0]));
    assert.equal(lifecycle.state, 'failed');
  });

  test('[broker-t536] a wrong config of a broker attached in a bootstrap hook fails the start', async () => {
    load({ BROKER_LATE_MEMORY_RETRIES: 'many' });
    steps.bootstrap = () => {
      LateMemory.createLate('late').configure(LateMemoryConfig).attach();
    };
    const lifecycle = testTool.lifecycle([BrokerHost, AppSetup]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    assert.ok(error.$causes[0] instanceof ConfigLoadError, String(error.$causes[0]));
  });

  test('[broker-t537] the listeners and producers of a broker attached in a bootstrap hook are prepared, declared and consume like those of one attached in time', async () => {
    const infra = testTool.infra();
    load();
    let late: RefusingBroker | undefined;
    steps.bootstrap = () => {
      // Left for its first use: its listener opens it at start.
      late = RefusingBroker.refusing('late').configure(COLD).attach();
    };
    let wasOpenAtReady: boolean | undefined;
    steps.ready = () => {
      wasOpenAtReady = late?.isConnected;
    };
    const lifecycle = testTool.lifecycle([BrokerHost, AppSetup, LateListener, LateProducer]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(wasOpenAtReady, true);
      assert.equal(late.opensBegun, 1);
      const connection = infra.checks.get('broker-late')?.connection;
      // The listeners first, then the producers, as at bootstrap.
      testMatch.same(connection?.users, [LateListener.name, LateProducer.name]);
      assert.equal(connection?.hasInbound, true);
      assert.equal(listeners.list().length, 1);
      assert.equal(late.running, 1);
      await new LateProducer().written('a');
      await late.drain();
      testMatch.same(heard, ['a']);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.running, 0);
    assert.equal(late.isConnected, false);
  });

  test('[broker-t538] a listener or a producer whose broker is never attached still fails the start with leyyo.broker.not-found', async () => {
    load();
    BrokerMemory.create().configure({}).attach();
    for (const cls of [LateListener, LateProducer]) {
      const lifecycle = testTool.lifecycle([BrokerHost, AppSetup, cls]);
      const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
      assert.equal((error as DeveloperError).code, 'leyyo.broker.not-found');
      testMatch.like(error.params, { name: 'late' });
      assert.equal(lifecycle.state, 'failed');
      assert.equal(listeners.list().length, 0);
    }
  });

  test('[broker-t539] a broker attached while the application runs opens on its first publish and closes at shutdown; an eager one that cannot open is logged as an error', async () => {
    const infra = testTool.infra();
    load({ CONNECTIONS_START_TRIES: '1' });
    const lifecycle = testTool.lifecycle([BrokerHost, AppSetup]);
    await lifecycle.start();
    const lines = logger.$testCapture();
    const late = BrokerMemory.create('runtime').configure(COLD).attach();
    try {
      assert.equal(connections.find('broker', 'runtime')?.isIdle, true);
      assert.ok(infra.checks.has('broker-runtime'));
      await late.publish('lates.entry-written', { data: 'a' });
      assert.equal(late.isConnected, true);
      const failing = FlakyBroker.flaky('failing').configure({ eager: true }).attach();
      failing.failOpen = new BrokerUnavailableError({ connection: 'failing', op: 'connect' });
      await testTool.until(() =>
        lines.some((line) => line.message === 'A broker attached after the start failed'),
      );
      assert.ok(
        (await testTool.rejectionOf(
          failing.publish('lates.entry-written', { data: 'a' }),
        )) instanceof BrokerUnavailableError,
      );
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[broker-t540] the payload check of a broker attached in a bootstrap hook is told its events once; a check that refuses them fails the start with its own error', async () => {
    load();
    const main = new PreparedCheck();
    const check = new PreparedCheck();
    BrokerMemory.create().configure({}).attach();
    brokerPayloadChecks.attach('main', main);
    steps.bootstrap = () => {
      BrokerMemory.create('late').configure(COLD).attach();
      // As a package's setup does, right after the attach.
      brokerPayloadChecks.attach('late', check);
    };
    const lifecycle = testTool.lifecycle([BrokerHost, AppSetup, LateProducer]);
    await lifecycle.start();
    try {
      assert.equal(main.prepared.length, 1);
      assert.equal(check.prepared.length, 1);
      testMatch.like(check.prepared[0]?.[0], {
        broker: 'late',
        topic: 'lates.entry-written',
        source: 'LateProducer.written',
      });
    } finally {
      await lifecycle.stop();
    }
    brokers.$testReset();
    connections.$testReset();
    const refusing = new PreparedCheck();
    refusing.refuse = new ServiceUnavailableError({ reason: 'registry down' });
    steps.bootstrap = () => {
      BrokerMemory.create('late').configure(COLD).attach();
      brokerPayloadChecks.attach('late', refusing);
    };
    BrokerMemory.create().configure({}).attach();
    const failing = testTool.lifecycle([BrokerHost, AppSetup, LateProducer]);
    const error = (await testTool.rejectionOf(failing.start())) as BaseError;
    testMatch.like(error.params, { target: 'BrokerHost', member: 'connectLate' });
    assert.equal(error.$causes[0], refusing.refuse);
  });

  test('[broker-t541] a bootstrap hook that says before: [BrokerHost] attaches in time; a broker attached after the shutdown is not opened', async () => {
    load();
    const lifecycle = testTool.lifecycle([BrokerHost, EarlySetup]);
    await lifecycle.start();
    try {
      assert.equal(connections.find('broker', 'early')?.isIdle, true);
      await brokers.get('early').publish('lates.entry-written', { data: 'a' });
    } finally {
      await lifecycle.stop();
    }
    const after = RefusingBroker.refusing('after').configure({ eager: true }).attach();
    await testTool.flush();
    assert.equal(after.isConnected, false);
    assert.equal(after.opensBegun, 0);
  });

  test('[broker-t542] the listeners of a broker attached in a bootstrap hook with its listeners off are held back, and listeners.start subscribes them', async () => {
    const infra = testTool.infra();
    load();
    let late: BrokerMemory | undefined;
    steps.bootstrap = () => {
      late = BrokerMemory.create('late')
        .configure({ ...COLD, listeners: false })
        .attach();
    };
    const lifecycle = testTool.lifecycle([BrokerHost, AppSetup, LateListener]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(late.isConnected, false);
      testMatch.same(listeners.held('late'), [LateListener.name]);
      testMatch.same(infra.checks.get('broker-late')?.connection?.users, [LateListener.name]);
      assert.equal(listeners.list().length, 0);
      await listeners.start('late');
      assert.equal(listeners.list().length, 1);
      await late.publish('lates.entry-written', { data: 'b' });
      await late.drain();
      testMatch.same(heard, ['b']);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[broker-t544] a setup left without .attach() that the last check of the start attaches is waited for: its wrong config fails the start', async () => {
    load({ BROKER_LATE_MEMORY_RETRIES: 'many' });
    BrokerMemory.create().configure({}).attach();
    steps.ready = () => {
      // Never attached by its author: the first read of the pool attaches it, which is the host's
      // own check at `verify`, after it waited for the late ones of the ready hooks.
      LateMemory.createLate('late').configure(LateMemoryConfig);
    };
    const lifecycle = testTool.lifecycle([BrokerHost, AppSetup, LateProducer]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    testMatch.like(error.params, { target: 'BrokerHost', member: 'connectLate' });
    assert.ok(error.$causes[0] instanceof ConfigLoadError, String(error.$causes[0]));
    assert.equal(lifecycle.state, 'failed');
  });
});
