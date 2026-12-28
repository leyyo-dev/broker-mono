import { afterEach, beforeAll, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  config,
  ConfigLoadError,
  connections,
  DeveloperError,
  logger,
  registry,
  Sealed,
  stereotypes,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerAuthenticationError,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  brokers,
  BrokerTimeoutError,
  BrokerUnavailableError,
} from '@leyyo/broker';
import {
  BROKER_KAFKA_CONFIG,
  BrokerKafka,
  BrokerKafkaConfig,
  kafkaCall,
} from '@leyyo/broker-kafka';
import confluent from '@confluentinc/kafka-javascript';
import type { PartitionReader as PartitionReaderOfSource } from '../src/partition-reader.ts';

// The reader is internal: its tests run on the sources only (see CONTRIBUTING.md). Under `dist` a
// static import would load a second copy of the package beside the built one.
const IS_DIST = process.env['LEYYO_TEST_MODE'] === 'dist';
let PartitionReader: typeof PartitionReaderOfSource;

beforeAll(async () => {
  if (!IS_DIST) {
    ({ PartitionReader } = await import('../src/partition-reader.ts'));
  }
});

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

describe('setup without a cluster', () => {
  test('[broker-t205] the client does not exist before connecting', () => {
    const broker = BrokerKafka.create('early')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    assert.equal(broker.isConnected, false);
    assert.throws(() => broker.native, testMatch.error({ code: 'leyyo.broker.not-open' }));
  });

  test('[broker-t206] connecting without the brokers of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const broker = BrokerKafka.create('none').configure(BROKER_KAFKA_CONFIG).attach();
    await assert.rejects(broker.connect(), ConfigLoadError);
  });

  test('[broker-t207] an empty list of brokers is a developer error', async () => {
    const broker = BrokerKafka.create('empty').configure({ brokers: [] }).attach();
    await assert.rejects(
      broker.connect(),
      testMatch.error({
        code: 'leyyo.broker.kafka.missing-brokers',
      }),
    );
  });
});

describe('stereotype', () => {
  test('[broker-t208] an attached Kafka broker is a `broker:kafka`', () => {
    const broker = BrokerKafka.create('typed')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    assert.equal(stereotypes.of(broker)?.kind, 'broker');
    assert.equal(stereotypes.of(broker)?.sub, 'kafka');
  });
});

describe('call fields', () => {
  test('[broker-t209] kafkaCall holds the partition and the offset of an event', async () => {
    await asl.$test({ kind: 'event' }, () => {
      kafkaCall.setAll({ partition: 2, offset: '40' });
      testMatch.same([kafkaCall.partition, kafkaCall.offset], [2, '40']);
      return Promise.resolve();
    });
  });

  test('[broker-t210] kafkaCall is only for event contexts', async () => {
    await asl.$test({ kind: 'http' }, () => {
      assert.throws(() => {
        kafkaCall.setAll({ partition: 0, offset: '0' });
      }, DeveloperError);
      return Promise.resolve();
    });
  });
});

describe('config', () => {
  test('[broker-t211] the main broker reads BROKER_KAFKA_*, another name its own keys', () => {
    const main = BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach();
    const events = BrokerKafka.create('events').configure(BROKER_KAFKA_CONFIG).attach();
    config.load({
      sources: [
        testTool.source(
          {
            BROKER_KAFKA_BROKERS: 'a:1;b:2',
            BROKER_KAFKA_EVENTS_BROKERS: 'c:3',
            BROKER_KAFKA_EVENTS_PARTITIONS: '1',
          },
          'env',
        ),
      ],
    });
    testMatch.same(main.$leyyo.options().brokers, ['a:1', 'b:2']);
    testMatch.like(events.$leyyo.options(), { brokers: ['c:3'], partitions: 1 });
  });

  test('[broker-t212] the retries of the config are checked when they are read', () => {
    const main = BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach();
    config.load({
      sources: [
        testTool.source({ BROKER_KAFKA_BROKERS: 'a:1', BROKER_KAFKA_RETRIES: '-1' }, 'env'),
      ],
    });
    assert.throws(
      () => main.$leyyo.options(),
      testMatch.error({ code: 'leyyo.broker.invalid-options' }),
    );
  });
});

describe('sealed fields', () => {
  test('[broker-t213] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerKafkaConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, [
      'brokers',
      'clientId',
      'eventLedger',
      'insecure',
      'shouldFrameSchemaId',
      'ssl',
    ]);
  });
});

describe('tries that outlast the poll interval', () => {
  /** A connected client whose consumers keep the settings they were made with. */
  const fakeKafka = (broker: BrokerKafka) => {
    const settings: { kafkaJS: Record<string, unknown> }[] = [];
    (broker as unknown as { _connected: unknown })._connected = {
      kafka: {
        consumer: (given: { kafkaJS: Record<string, unknown> }) => {
          settings.push(given);
          return {
            connect: () => Promise.resolve(),
            subscribe: () => Promise.resolve(),
            run: () => Promise.resolve(),
            disconnect: () => Promise.resolve(),
          };
        },
      },
      producer: { disconnect: () => Promise.resolve() },
      admin: {
        listTopics: () => Promise.resolve(['orders.order-created', 'orders.order-created.dlq']),
        disconnect: () => Promise.resolve(),
      },
    };
    return settings;
  };

  test('[broker-t214] tries that may take longer than a rebalance may wait for a member are refused', async () => {
    const broker = BrokerKafka.create('evicted')
      .configure({ brokers: ['localhost:1'], retries: 100, handlerTimeoutMs: 3_600_000 })
      .attach();
    const settings = fakeKafka(broker);
    await assert.rejects(
      broker.subscribe({
        topics: 'orders.order-created',
        purpose: 'billing',
        handler: () => Promise.resolve(),
      }),
      testMatch.error({ code: 'leyyo.broker.kafka.handling-too-long' }),
    );
    assert.equal(settings.length, 0);
  });

  test('[broker-t215] the poll interval of a consumer outlasts its tries; the defaults keep the library one', async () => {
    const broker = BrokerKafka.create('patient')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    const settings = fakeKafka(broker);
    // Defaults: 4 tries of 60 s with 3 s of grace and 7 s of waits stay within the library's 300 s.
    const plain = await broker.subscribe({
      topics: 'orders.order-created',
      purpose: 'billing',
      handler: () => Promise.resolve(),
    });
    // 6 tries of 10 min with 30 s of grace, 1 + 2 + 4 + 8 + 16 s of waits, and 30 s for the dead
    // letter.
    const slow = await broker.subscribe({
      topics: 'orders.order-created',
      purpose: 'reports',
      retries: 5,
      handlerTimeoutMs: 600_000,
      handler: () => Promise.resolve(),
    });
    assert.equal(settings[0]?.kafkaJS['rebalanceTimeout'], undefined);
    assert.equal(settings[1]?.kafkaJS['rebalanceTimeout'], 6 * 630_000 + 31_000 + 30_000);
    await plain.stop();
    await slow.stop();
  });
});

describe('failures of the cluster', () => {
  test('[broker-t429] stopping during Kafka recovery backoff prevents a replacement from joining', async () => {
    const broker = BrokerKafka.create('cancel-recovery')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    const disconnect = vi.fn(() => Promise.resolve());
    const create = vi.fn(() => ({
      connect: () => Promise.resolve(),
      subscribe: () => Promise.resolve(),
      run: () => Promise.reject(Object.assign(new Error('native state lost'), { code: -172 })),
      disconnect,
    }));
    const inner = broker as unknown as {
      _connected: unknown;
      wait(ms: number, signal: AbortSignal): Promise<void>;
      consume(options: object): Promise<{ isRunning(): boolean; stop(): Promise<void> }>;
    };
    inner._connected = {
      kafka: { consumer: create },
      admin: {
        fetchOffsets: () => Promise.resolve([]),
        fetchTopicOffsets: () => Promise.resolve([]),
      },
    };
    const enteredBackoff = Promise.withResolvers<undefined>();
    const wait = vi.spyOn(inner, 'wait').mockImplementation(
      (_ms, signal) =>
        new Promise<void>((resolve) => {
          signal.addEventListener(
            'abort',
            () => {
              resolve();
            },
            { once: true },
          );
          enteredBackoff.resolve(undefined);
        }),
    );
    const consumer = await inner.consume({
      group: 'billing.invoices',
      topics: ['orders.order-created'],
      fromBeginning: false,
      isBroadcast: false,
      activationOutcome: Promise.resolve(true),
      onMessage: () => Promise.resolve(),
    });
    try {
      await enteredBackoff.promise;
      assert.equal(consumer.isRunning(), false);
      assert.equal(disconnect.mock.calls.length, 1);
    } finally {
      await consumer.stop();
      wait.mockRestore();
      inner._connected = undefined;
    }
    assert.equal(create.mock.calls.length, 1);
  });

  test('[broker-t427] a deferred Kafka poller failure leaves the consumer down and stoppable', async () => {
    const broker = BrokerKafka.create('activation')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    const run = vi.fn(() => Promise.reject(new Error('injected run failure')));
    const disconnect = vi.fn(() => Promise.resolve());
    const inner = broker as unknown as {
      _connected: unknown;
      consume(options: object): Promise<{ isRunning(): boolean; stop(): Promise<void> }>;
    };
    inner._connected = {
      kafka: {
        consumer: () => ({
          connect: () => Promise.resolve(),
          subscribe: () => Promise.resolve(),
          run,
          disconnect,
        }),
      },
      admin: {
        fetchOffsets: () => Promise.resolve([]),
        fetchTopicOffsets: () => Promise.resolve([]),
      },
    };
    const outcome = Promise.withResolvers<boolean>();
    try {
      const consumer = await inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        activationOutcome: outcome.promise,
        onMessage: () => Promise.resolve(),
      });
      try {
        assert.equal(run.mock.calls.length, 0);
        outcome.resolve(true);
        await vi.waitFor(() => {
          assert.equal(run.mock.calls.length, 1);
          assert.equal(consumer.isRunning(), false);
        });
      } finally {
        await consumer.stop();
      }
      assert.equal(disconnect.mock.calls.length, 1);
    } finally {
      outcome.resolve(false);
      inner._connected = undefined;
    }
  });

  test('[broker-t216] a message too large, a full queue or a quota, and a timeout fail the call only, by the code of librdkafka', () => {
    const broker = BrokerKafka.create('limits')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    const failure = (code: number, name = 'KafkaJSError'): Error =>
      Object.assign(new Error(`code ${String(code)}`), { name, code });
    const big = map(failure(10, 'KafkaJSProtocolError'));
    assert.ok(big instanceof BrokerMessageTooLargeError);
    assert.equal(big.params['$status'], 413);
    const busy = map(failure(-184));
    assert.ok(busy instanceof BrokerQuotaError);
    assert.equal(busy.params['$status'], 429);
    assert.ok(map(failure(89)) instanceof BrokerQuotaError);
    assert.ok(map(failure(-192)) instanceof BrokerTimeoutError);
    assert.ok(map(failure(-1, 'KafkaJSTimeout')) instanceof BrokerTimeoutError);
    assert.ok(map(failure(-195, 'KafkaJSConnectionError')) instanceof BrokerUnavailableError);
  });

  test('[broker-t217] a consumer that cannot subscribe is disconnected before the error is thrown', async () => {
    const broker = BrokerKafka.create('leaking')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    const calls: string[] = [];
    (broker as unknown as { _connected: unknown })._connected = {
      kafka: {
        consumer: () => ({
          connect: () => {
            calls.push('connect');
            return Promise.resolve();
          },
          subscribe: () => {
            calls.push('subscribe');
            return Promise.reject(new Error('not authorized for the topic'));
          },
          run: () => {
            calls.push('run');
            return Promise.resolve();
          },
          disconnect: () => {
            calls.push('disconnect');
            return Promise.resolve();
          },
        }),
      },
    };
    await assert.rejects(
      (broker as unknown as { consume(options: object): Promise<unknown> }).consume({
        group: 'billing.invoices',
        topics: ['orders.order-placed'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: () => Promise.resolve(),
      }),
      /not authorized/,
    );
    (broker as unknown as { _connected: unknown })._connected = undefined;
    testMatch.same(calls, ['connect', 'subscribe', 'disconnect']);
  });
});

describe('the health check and refused grants', () => {
  test('[broker-t218] the health check asks the cluster for its topics; refused credentials or grants are BrokerAuthenticationError', async () => {
    const broker = BrokerKafka.create('pinged')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    const inner = broker as unknown as { _connected: unknown };
    let asked = 0;
    inner._connected = {
      kafka: {},
      producer: {},
      admin: {
        listTopics: () => {
          asked++;
          return Promise.resolve([]);
        },
      },
    };
    try {
      await broker.ping();
      assert.equal(asked, 1);
    } finally {
      inner._connected = undefined;
    }
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    for (const code of [-169, 29, 30, 31, 58]) {
      const refused = map(Object.assign(new Error('refused'), { name: 'KafkaJSError', code }));
      assert.ok(refused instanceof BrokerAuthenticationError, String(code));
    }
  });
});

describe('what cannot crash or leak', () => {
  test('[broker-t219] a hook that throws while the partitions are told is logged; the process goes on', async () => {
    const broker = BrokerKafka.create('rebalanced')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    let rebalance: () => void = () => undefined;
    (broker as unknown as { _connected: unknown })._connected = {
      kafka: {
        consumer: (given: { rebalance_cb: () => void }) => {
          rebalance = given.rebalance_cb;
          return {
            connect: () => Promise.resolve(),
            subscribe: () => Promise.resolve(),
            run: () => Promise.resolve(),
            disconnect: () => Promise.resolve(),
            assignment: () => [{ topic: 'orders.order-placed', partitions: [0] }],
          };
        },
      },
    };
    const lines = logger.$testCapture();
    try {
      let told = 0;
      await (broker as unknown as { consume(options: object): Promise<unknown> }).consume({
        group: 'billing.invoices',
        topics: ['orders.order-placed'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: () => Promise.resolve(),
        onAssigned: () => {
          told++;
          throw new Error('a hook failed');
        },
      });
      rebalance();
      await testTool.settle(10);
      assert.equal(told, 1);
      assert.equal(
        lines.some((l) => l.message === 'the partitions of a consumer could not be told'),
        true,
      );
    } finally {
      logger.$testReset();
      (broker as unknown as { _connected: unknown })._connected = undefined;
    }
  });

  test('[broker-t220] an open whose admin client is refused disconnects the producer it connected', async () => {
    const calls: string[] = [];
    const producer = vi.spyOn(confluent.KafkaJS.Kafka.prototype, 'producer').mockImplementation(
      () =>
        ({
          connect: () => {
            calls.push('producer.connect');
            return Promise.resolve();
          },
          disconnect: () => {
            calls.push('producer.disconnect');
            return Promise.resolve();
          },
        }) as never,
    );
    const admin = vi.spyOn(confluent.KafkaJS.Kafka.prototype, 'admin').mockImplementation(
      () =>
        ({
          connect: () => {
            calls.push('admin.connect');
            return Promise.reject(new Error('not authorized'));
          },
          disconnect: () => {
            calls.push('admin.disconnect');
            return Promise.resolve();
          },
        }) as never,
    );
    try {
      const broker = BrokerKafka.create('half-open')
        .configure({ brokers: ['localhost:1'] })
        .attach();
      await assert.rejects(broker.connect(), BrokerUnavailableError);
      assert.equal(broker.isConnected, false);
      testMatch.same(calls, [
        'producer.connect',
        'admin.connect',
        'producer.disconnect',
        'admin.disconnect',
      ]);
    } finally {
      producer.mockRestore();
      admin.mockRestore();
    }
  });

  test('[broker-t606] a cluster that does not answer after an error of the library marks the broker down until it answers, also with a refusal', async () => {
    let logged: ((message: string) => void) | undefined;
    let isReachable = true;
    let isRefused = false;
    const idle = { connect: () => Promise.resolve(), disconnect: () => Promise.resolve() };
    const lost = Object.assign(new Error('Local: Timed out'), { name: 'KafkaJSError', code: -185 });
    const refused = Object.assign(new Error('Broker: Cluster authorization failed'), {
      name: 'KafkaJSError',
      code: confluent.KafkaJS.ErrorCodes.ERR_CLUSTER_AUTHORIZATION_FAILED,
    });
    const producer = vi
      .spyOn(confluent.KafkaJS.Kafka.prototype, 'producer')
      .mockImplementation((given) => {
        logged = (message) => {
          given?.kafkaJS?.logger?.error(message);
        };
        return { ...idle, send: () => Promise.reject(lost) } as never;
      });
    const admin = vi.spyOn(confluent.KafkaJS.Kafka.prototype, 'admin').mockReturnValue({
      ...idle,
      listTopics: () =>
        isRefused
          ? Promise.reject(refused)
          : isReachable
            ? Promise.resolve([])
            : Promise.reject(lost),
      createTopics: () => Promise.resolve(true),
    } as never);
    connections.markOptional('broker', 'outage');
    const broker = BrokerKafka.create('outage')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    (broker as unknown as { retryDelayOf(failures: number): number }).retryDelayOf = () => 5;
    try {
      await connections.open({
        area: 'broker',
        name: 'outage',
        open: () => broker.connect(),
        unavailable: () => new BrokerUnavailableError({ connection: 'outage', op: 'down' }),
      });
      const isUp = (): boolean | undefined => connections.find('broker', 'outage')?.isUp;
      const map = (): unknown =>
        (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(lost, 'op');
      // One broker lost, or an idle connection closed: the cluster still answers.
      logged?.('Error: broker transport failure');
      await testTool.settle(20);
      assert.equal(isUp(), true);
      assert.ok(map() instanceof BrokerTimeoutError);
      isReachable = false;
      logged?.('Error: all broker connections are down');
      await vi.waitFor(() => {
        assert.equal(isUp(), false);
      });
      assert.ok(map() instanceof BrokerUnavailableError);
      await assert.rejects(
        broker.publish('orders.order-placed', { data: 1 }),
        BrokerUnavailableError,
      );
      isReachable = true;
      await vi.waitFor(() => {
        assert.equal(isUp(), true);
      });
      // It answers again, but refuses the question: it is reached, so it is not down.
      isReachable = false;
      logged?.('Error: all broker connections are down');
      await vi.waitFor(() => {
        assert.equal(isUp(), false);
      });
      isRefused = true;
      await vi.waitFor(() => {
        assert.equal(isUp(), true);
      });
      assert.ok(map() instanceof BrokerTimeoutError);
    } finally {
      await broker.close();
      connections.stop('broker');
      connections.$testReset();
      producer.mockRestore();
      admin.mockRestore();
    }
  });
});

/** A consumer of the library as the reader drives it: what it was asked, in order. */
const fakeConsumer = () => {
  const calls: string[] = [];
  const commits: { topic: string; partition: number; offset: string }[][] = [];
  const at = (topics: { topic: string; partitions?: number[] }[]): string =>
    topics.map((t) => `${t.topic}:${(t.partitions ?? []).join(',')}`).join(' ');
  const consumer = {
    pause: (topics: { topic: string; partitions?: number[] }[]) => {
      calls.push(`pause ${at(topics)}`);
    },
    resume: (topics: { topic: string; partitions?: number[] }[]) => {
      calls.push(`resume ${at(topics)}`);
    },
    seek: (to: { topic: string; partition: number; offset: string }) => {
      calls.push(`seek ${to.topic}:${String(to.partition)}@${to.offset}`);
    },
    commitOffsets: (offsets: { topic: string; partition: number; offset: string }[] = []) => {
      commits.push(offsets);
      return Promise.resolve();
    },
  };
  return { consumer, calls, commits };
};

/** A wire message of the library on a partition at an offset. */
const messageAt = (offset: string, value = '1') => ({
  key: null,
  value: Buffer.from(value),
  headers: {},
  offset,
  timestamp: '0',
  attributes: 0,
  size: 1,
});

/** The options of a consumer with `onMessage`. */
const optionsWith = (
  onMessage: (
    topic: string,
    wire: { deliveryCount?: number; value: string | Uint8Array },
  ) => Promise<void>,
) => ({
  group: 'orders.billing',
  topics: ['orders.order-created'],
  fromBeginning: false,
  isBroadcast: false,
  onMessage,
});

const TOPIC = 'orders.order-created';
const textOf = (v: unknown): string | undefined => (typeof v === 'string' ? v : undefined);

describe('deliveries', () => {
  test.skipIf(IS_DIST)(
    '[broker-t296] the driver counts the deliveries of an offset given back, per partition',
    async () => {
      const { consumer, calls } = fakeConsumer();
      const counts: (number | undefined)[] = [];
      let failures = 2;
      const reader = new PartitionReader(
        consumer,
        optionsWith((_topic, wire) => {
          counts.push(wire.deliveryCount);
          return failures-- > 0 ? Promise.reject(new Error('given back')) : Promise.resolve();
        }),
        1,
        textOf,
      );
      // The library reads a message given back again from its offset (the seek).
      for (const [offset, partition] of [
        ['7', 0],
        ['7', 0],
        ['7', 0],
        ['8', 0],
        ['7', 1],
      ] as const) {
        const before = counts.length;
        reader.take(TOPIC, partition, messageAt(offset) as never);
        await testTool.until(() => counts.length > before, { timeoutMs: 1000, intervalMs: 1 });
        await testTool.settle(5);
      }
      await reader.stop();
      // Handled: the next offset starts again at one, as does another partition.
      testMatch.same(counts, [1, 2, 3, 1, 1]);
      testMatch.same(
        calls.filter((c) => c.startsWith('seek')),
        [`seek ${TOPIC}:0@7`, `seek ${TOPIC}:0@7`],
      );
    },
  );
});

describe('partitions taken away', () => {
  test('[broker-t631] a lost partition aborts the lease of the message in hand; a graceful revoke waits for it', async () => {
    const broker = BrokerKafka.create('taken')
      .configure({ brokers: ['127.0.0.1:1'] })
      .attach();
    type Rebalance = (
      err: { code: number },
      assignment: { topic: string; partition: number }[],
      fns?: { assignmentLost: () => boolean },
    ) => Promise<unknown>;
    let rebalance: Rebalance = () => Promise.resolve();
    let take: (given: object) => Promise<void> = () => Promise.resolve();
    (broker as unknown as { _connected: unknown })._connected = {
      kafka: {
        consumer: (given: { rebalance_cb: Rebalance }) => {
          rebalance = given.rebalance_cb;
          return {
            ...fakeConsumer().consumer,
            connect: () => Promise.resolve(),
            subscribe: () => Promise.resolve(),
            run: (how: { eachMessage: typeof take }) => {
              take = how.eachMessage;
              return Promise.resolve();
            },
            disconnect: () => Promise.resolve(),
            assignment: () => [],
          };
        },
      },
    };
    const leases: (AbortSignal | undefined)[] = [];
    let gate = Promise.withResolvers<undefined>();
    await (broker as unknown as { consume(options: object): Promise<unknown> }).consume({
      ...optionsWith((_topic, wire) => {
        leases.push((wire as { leaseLost?: AbortSignal }).leaseLost);
        return gate.promise.then(() => undefined);
      }),
    });
    const revoke = { code: confluent.CODES.ERRORS.ERR__REVOKE_PARTITIONS };
    const partitions = [{ topic: TOPIC, partition: 0 }];

    await take({ topic: TOPIC, partition: 0, message: messageAt('7') });
    await testTool.until(() => leases.length === 1);
    let isRevoked = false;
    const graceful = rebalance(revoke, partitions, { assignmentLost: () => false }).then(() => {
      isRevoked = true;
    });
    await testTool.settle(5);
    assert.equal(isRevoked, false);
    assert.equal(leases[0]?.aborted, false);
    gate.resolve(undefined);
    await graceful;
    assert.equal(leases[0].aborted, false);

    gate = Promise.withResolvers<undefined>();
    await take({ topic: TOPIC, partition: 0, message: messageAt('8') });
    await testTool.until(() => leases.length === 2);
    const lost = rebalance(revoke, partitions, { assignmentLost: () => true });
    assert.equal(leases[1]?.aborted, true);
    assert.ok(leases[1].reason instanceof BrokerUnavailableError);
    assert.equal(leases[1].reason.params['op'], 'partition');
    // The signal of the partition before belongs to its own assignment.
    assert.equal(leases[0].aborted, false);
    gate.resolve(undefined);
    await lost;
    brokers.$testReset();
  });
});

describe('idempotent producer and concurrent partitions', () => {
  /** A connected client whose consumers keep the settings of their `run`. */
  const fakeRuns = (broker: BrokerKafka) => {
    const runs: Record<string, unknown>[] = [];
    (broker as unknown as { _connected: unknown })._connected = {
      kafka: {
        consumer: () => ({
          connect: () => Promise.resolve(),
          subscribe: () => Promise.resolve(),
          run: (given: Record<string, unknown>) => {
            runs.push(given);
            return Promise.resolve();
          },
          disconnect: () => Promise.resolve(),
          commitOffsets: () => Promise.resolve(),
          pause: () => undefined,
          resume: () => undefined,
          seek: () => undefined,
        }),
      },
      producer: { disconnect: () => Promise.resolve() },
      admin: {
        listTopics: () => Promise.resolve(['orders.order-created', 'orders.order-created.dlq']),
        disconnect: () => Promise.resolve(),
      },
    };
    return runs;
  };

  test('[broker-t310] the producer is idempotent, with every replica acknowledging and at most 5 requests in flight', async () => {
    const given: unknown[] = [];
    const producer = vi
      .spyOn(confluent.KafkaJS.Kafka.prototype, 'producer')
      .mockImplementation((settings) => {
        given.push(settings);
        return {
          connect: () => Promise.resolve(),
          disconnect: () => Promise.resolve(),
        } as never;
      });
    const admin = vi.spyOn(confluent.KafkaJS.Kafka.prototype, 'admin').mockImplementation(
      () =>
        ({
          connect: () => Promise.reject(new Error('stop here')),
          disconnect: () => Promise.resolve(),
        }) as never,
    );
    try {
      const broker = BrokerKafka.create('idempotent')
        .configure({ brokers: ['localhost:1'] })
        .native({ retry: { retries: 8 } })
        .attach();
      await assert.rejects(broker.connect(), BrokerUnavailableError);
      testMatch.like(given, [{ kafkaJS: { idempotent: true, acks: -1, maxInFlightRequests: 5 } }]);
    } finally {
      producer.mockRestore();
      admin.mockRestore();
    }
  });

  test('[broker-t311] a consumer handles `concurrency` partitions at once, `partitions` (3) when missing, at least one', async () => {
    const cases: [object, number][] = [
      [{}, 3],
      [{ partitions: 6 }, 6],
      [{ partitions: 6, concurrency: 2 }, 2],
      [{ concurrency: 0 }, 1],
    ];
    for (const [index, [options, expected]] of cases.entries()) {
      const broker = BrokerKafka.create(`parallel-${String(index)}`)
        .configure({ brokers: ['localhost:1'], ...options })
        .attach();
      const runs = fakeRuns(broker);
      let running = 0;
      let most = 0;
      let release: () => void = () => undefined;
      const held = new Promise<void>((resolve) => {
        release = resolve;
      });
      const sub = await broker.subscribe({
        topics: 'orders.order-created',
        purpose: 'billing',
        handler: async () => {
          running++;
          most = Math.max(most, running);
          await held;
          running--;
        },
      });
      // The library reads with one worker and hands every message over at once.
      testMatch.like(runs[0], { partitionsConsumedConcurrently: 1 });
      const eachMessage = runs[0]?.['eachMessage'] as (payload: object) => Promise<void>;
      for (let partition = 0; partition < 8; partition++) {
        await eachMessage({
          topic: 'orders.order-created',
          partition,
          message: messageAt('0', '{}'),
        });
      }
      await testTool.until(() => most === expected, { timeoutMs: 1000, intervalMs: 1 });
      await testTool.settle(20);
      assert.equal(most, expected);
      release();
      await sub.stop();
    }
  });

  test.skipIf(IS_DIST)(
    '[broker-t312] the deliveries of two partitions handled at once are counted apart',
    async () => {
      const { consumer } = fakeConsumer();
      const counts: string[] = [];
      // Partition 0 fails twice while partition 1 fails once, the tries interleaved.
      const failures = new Map([
        [0, 2],
        [1, 1],
      ]);
      const reader = new PartitionReader(
        consumer,
        optionsWith(async (_topic, wire) => {
          const partition = Number(wire.value);
          counts.push(`${String(partition)}:${String(wire.deliveryCount)}`);
          await testTool.settle(5);
          const left = failures.get(partition) ?? 0;
          failures.set(partition, left - 1);
          if (left > 0) {
            throw new Error('given back');
          }
        }),
        2,
        textOf,
      );
      const deliver = async (...partitions: number[]): Promise<void> => {
        const before = counts.length;
        for (const partition of partitions) {
          reader.take(TOPIC, partition, messageAt('7', String(partition)) as never);
        }
        await testTool.until(() => counts.length === before + partitions.length, {
          timeoutMs: 1000,
          intervalMs: 1,
        });
        await testTool.settle(10);
      };
      await deliver(0, 1);
      await deliver(0, 1);
      // Partition 1 is done; partition 0 comes a third time.
      await deliver(0);
      await reader.stop();
      testMatch.same(counts.sort(), ['0:1', '0:2', '0:3', '1:1', '1:2']);
    },
  );

  test.skipIf(IS_DIST)(
    '[broker-t340] a partition that falls behind is paused, and resumed once half of it is done',
    async () => {
      const { consumer, calls } = fakeConsumer();
      let release: () => void = () => undefined;
      const held = new Promise<void>((resolve) => {
        release = resolve;
      });
      const handled: string[] = [];
      const reader = new PartitionReader(
        consumer,
        optionsWith(async (_topic, wire) => {
          await held;
          handled.push(String(wire.value));
        }),
        1,
        textOf,
      );
      for (let offset = 0; offset < 120; offset++) {
        reader.take(TOPIC, 0, messageAt(String(offset), String(offset)) as never);
      }
      // Paused once, at the 100th message waiting; the library reads the rest again after the resume.
      testMatch.same(calls, [`pause ${TOPIC}:0`]);
      release();
      await testTool.until(() => handled.length === 120, { timeoutMs: 2000, intervalMs: 1 });
      testMatch.same(calls, [`pause ${TOPIC}:0`, `resume ${TOPIC}:0`]);
      testMatch.same(
        handled,
        Array.from({ length: 120 }, (_, i) => String(i)),
      );
      await reader.stop();
    },
  );

  test.skipIf(IS_DIST)(
    '[broker-t341] the next offset of each handled message is committed; a message given back drops those behind it and is read again',
    async () => {
      const { consumer, calls, commits } = fakeConsumer();
      const reader = new PartitionReader(
        consumer,
        optionsWith((_topic, wire) =>
          wire.value === 'bad' ? Promise.reject(new Error('given back')) : Promise.resolve(),
        ),
        2,
        textOf,
      );
      reader.take(TOPIC, 0, messageAt('3') as never);
      reader.take(TOPIC, 0, messageAt('4') as never);
      reader.take(TOPIC, 1, messageAt('10', 'bad') as never);
      reader.take(TOPIC, 1, messageAt('11') as never);
      await testTool.until(
        () => calls.length === 1 && commits.flat().some((c) => c.offset === '5'),
        {
          timeoutMs: 1000,
          intervalMs: 1,
        },
      );
      await reader.stop();
      // Partition 1 commits nothing: its first message was given back, the one behind it dropped.
      const last = new Map<string, string>();
      for (const c of commits.flat()) {
        last.set(`${c.topic}:${String(c.partition)}`, c.offset);
      }
      testMatch.same([...last.entries()], [[`${TOPIC}:0`, '5']]);
      testMatch.same(calls, [`seek ${TOPIC}:1@10`]);
    },
  );

  test.skipIf(IS_DIST)(
    '[broker-t343] a revoke waits for the message in hand of its partitions, commits it and drops the rest',
    async () => {
      const { consumer, commits } = fakeConsumer();
      let release: () => void = () => undefined;
      const held = new Promise<void>((resolve) => {
        release = resolve;
      });
      const handled: string[] = [];
      const reader = new PartitionReader(
        consumer,
        optionsWith(async (_topic, wire) => {
          await held;
          handled.push(String(wire.value));
        }),
        1,
        textOf,
      );
      reader.take(TOPIC, 0, messageAt('3', 'a') as never);
      reader.take(TOPIC, 0, messageAt('4', 'b') as never);
      // `a` is in hand.
      await testTool.settle(10);
      let isRevoked = false;
      const revoking = reader.revoke([{ topic: TOPIC, partition: 0 }]).then(() => {
        isRevoked = true;
      });
      await testTool.settle(10);
      assert.equal(isRevoked, false);
      release();
      await revoking;
      // The one in hand ended and is committed; the next owner reads `b` from offset 4.
      testMatch.same(handled, ['a']);
      testMatch.same(commits.flat(), [{ topic: TOPIC, partition: 0, offset: '4' }]);
      await reader.stop();
    },
  );

  test('[broker-t313] BROKER_KAFKA_CONCURRENCY is read and stays open, a tuning field', () => {
    const main = BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach();
    config.load({
      sources: [
        testTool.source({ BROKER_KAFKA_BROKERS: 'a:1', BROKER_KAFKA_CONCURRENCY: '8' }, 'env'),
      ],
    });
    testMatch.like(main.$leyyo.options(), { concurrency: 8 });
    const sealed = registry
      .decoratorsOf(BrokerKafkaConfig, { def: registry.get(Sealed) })
      .map((e) => e.member);
    assert.equal(sealed.includes('concurrency'), false);
  });
});
