import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  config,
  ConfigLoadError,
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
    testMatch.same(sealed, ['brokers', 'clientId', 'ssl']);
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

  test('[broker-t214] tries that may take longer than Kafka lets a member go without polling are refused', async () => {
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
      await assert.rejects(broker.connect());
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
});

describe('deliveries', () => {
  test('[broker-t296] the driver counts the deliveries of an offset given back, per partition', async () => {
    const broker = BrokerKafka.create('deliveries')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    type EachMessage = (payload: {
      topic: string;
      partition: number;
      message: { key: null; value: Buffer; headers: object; offset: string };
    }) => Promise<void>;
    let eachMessage: EachMessage = () => Promise.resolve();
    const consumer = {
      run: (config: { eachMessage: EachMessage }) => {
        eachMessage = config.eachMessage;
        return Promise.resolve();
      },
    };
    const counts: (number | undefined)[] = [];
    let failures = 2;
    const options = {
      group: 'orders.billing',
      topics: ['orders.order-created'],
      fromBeginning: false,
      isBroadcast: false,
      onMessage: (_topic: string, wire: { deliveryCount?: number }) => {
        counts.push(wire.deliveryCount);
        return failures-- > 0 ? Promise.reject(new Error('given back')) : Promise.resolve();
      },
    };
    await (
      broker as unknown as {
        _startReading(c: typeof consumer, o: typeof options, n: number): Promise<void>;
      }
    )._startReading(consumer, options, 1);
    const deliver = (offset: string, partition = 0): Promise<void> =>
      eachMessage({
        topic: 'orders.order-created',
        partition,
        message: { key: null, value: Buffer.from('1'), headers: {}, offset },
      }).catch(() => undefined);
    await deliver('7');
    await deliver('7');
    await deliver('7');
    // Handled: the next offset starts again at one, as does another partition.
    await deliver('8');
    await deliver('7', 1);
    testMatch.same(counts, [1, 2, 3, 1, 1]);
    assert.equal(failures < 0, true);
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
      await assert.rejects(broker.connect());
      testMatch.same(given, [{ kafkaJS: { idempotent: true, acks: -1, maxInFlightRequests: 5 } }]);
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
      const sub = await broker.subscribe({
        topics: 'orders.order-created',
        purpose: 'billing',
        handler: () => Promise.resolve(),
      });
      assert.equal(runs[0]?.['partitionsConsumedConcurrently'], expected);
      await sub.stop();
    }
  });

  test('[broker-t312] the deliveries of two partitions handled at once are counted apart', async () => {
    const broker = BrokerKafka.create('apart')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    type EachMessage = (payload: {
      topic: string;
      partition: number;
      message: { key: null; value: Buffer; headers: object; offset: string };
    }) => Promise<void>;
    let eachMessage: EachMessage = () => Promise.resolve();
    const consumer = {
      run: (config: { eachMessage: EachMessage }) => {
        eachMessage = config.eachMessage;
        return Promise.resolve();
      },
    };
    const counts: string[] = [];
    // Partition 0 fails twice while partition 1 fails once, the tries interleaved.
    const failures = new Map([
      [0, 2],
      [1, 1],
    ]);
    const options = {
      group: 'orders.billing',
      topics: ['orders.order-created'],
      fromBeginning: false,
      isBroadcast: false,
      onMessage: async (_topic: string, wire: { deliveryCount?: number; value: string }) => {
        const partition = Number(wire.value);
        counts.push(`${String(partition)}:${String(wire.deliveryCount)}`);
        await testTool.settle(5);
        const left = failures.get(partition) ?? 0;
        failures.set(partition, left - 1);
        if (left > 0) {
          throw new Error('given back');
        }
      },
    };
    await (
      broker as unknown as {
        _startReading(c: typeof consumer, o: typeof options, n: number): Promise<void>;
      }
    )._startReading(consumer, options, 2);
    const deliver = (partition: number, offset: string): Promise<void> =>
      eachMessage({
        topic: 'orders.order-created',
        partition,
        message: { key: null, value: Buffer.from(String(partition)), headers: {}, offset },
      }).catch(() => undefined);
    await Promise.all([deliver(0, '7'), deliver(1, '7')]);
    await Promise.all([deliver(0, '7'), deliver(1, '7')]);
    // Partition 1 is done; partition 0 comes a third time.
    await deliver(0, '7');
    testMatch.same(counts.sort(), ['0:1', '0:2', '0:3', '1:1', '1:2']);
  });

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
