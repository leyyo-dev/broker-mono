import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  config,
  ConfigLoadError,
  DeveloperError,
  envSource,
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

describe('[3.1] setup without a cluster', () => {
  test('[3.1.1] the client does not exist before connecting', () => {
    const broker = BrokerKafka.create('early')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    assert.equal(broker.isConnected, false);
    assert.throws(() => broker.native, testMatch.error({ code: 'leyyo.broker.not-open' }));
  });

  test('[3.1.2] connecting without the brokers of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const broker = BrokerKafka.create('none').configure(BROKER_KAFKA_CONFIG).attach();
    await assert.rejects(broker.connect(), ConfigLoadError);
  });

  test('[3.1.3] an empty list of brokers is a developer error', async () => {
    const broker = BrokerKafka.create('empty').configure({ brokers: [] }).attach();
    await assert.rejects(
      broker.connect(),
      testMatch.error({
        code: 'leyyo.broker.kafka.missing-brokers',
      }),
    );
  });
});

describe('[3.2] stereotype', () => {
  test('[3.2.1] an attached Kafka broker is a `broker:kafka`', () => {
    const broker = BrokerKafka.create('typed')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    assert.equal(stereotypes.of(broker)?.kind, 'broker');
    assert.equal(stereotypes.of(broker)?.sub, 'kafka');
  });
});

describe('[3.3] call fields', () => {
  test('[3.3.1] kafkaCall holds the partition and the offset of an event', async () => {
    await asl.$test({ kind: 'event' }, () => {
      kafkaCall.setAll({ partition: 2, offset: '40' });
      testMatch.same([kafkaCall.partition, kafkaCall.offset], [2, '40']);
      return Promise.resolve();
    });
  });

  test('[3.3.2] kafkaCall is only for event contexts', async () => {
    await asl.$test({ kind: 'http' }, () => {
      assert.throws(() => {
        kafkaCall.setAll({ partition: 0, offset: '0' });
      }, DeveloperError);
      return Promise.resolve();
    });
  });
});

describe('[3.4] config', () => {
  test('[3.4.1] the main broker reads BROKER_KAFKA_*, another name its own keys', () => {
    process.env['BROKER_KAFKA_BROKERS'] = 'a:1;b:2';
    process.env['BROKER_KAFKA_EVENTS_BROKERS'] = 'c:3';
    process.env['BROKER_KAFKA_EVENTS_PARTITIONS'] = '1';
    try {
      const main = BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach();
      const events = BrokerKafka.create('events').configure(BROKER_KAFKA_CONFIG).attach();
      config.load({ sources: [envSource()] });
      testMatch.same(main.$leyyo.options().brokers, ['a:1', 'b:2']);
      testMatch.like(events.$leyyo.options(), { brokers: ['c:3'], partitions: 1 });
    } finally {
      delete process.env['BROKER_KAFKA_BROKERS'];
      delete process.env['BROKER_KAFKA_EVENTS_BROKERS'];
      delete process.env['BROKER_KAFKA_EVENTS_PARTITIONS'];
    }
  });

  test('[3.4.2] the retries of the config are checked when they are read', () => {
    process.env['BROKER_KAFKA_BROKERS'] = 'a:1';
    process.env['BROKER_KAFKA_RETRIES'] = '-1';
    try {
      const main = BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach();
      config.load({ sources: [envSource()] });
      assert.throws(
        () => main.$leyyo.options(),
        testMatch.error({ code: 'leyyo.broker.invalid-options' }),
      );
    } finally {
      delete process.env['BROKER_KAFKA_BROKERS'];
      delete process.env['BROKER_KAFKA_RETRIES'];
    }
  });
});

describe('[3.5] sealed fields', () => {
  test('[3.5.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerKafkaConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, ['brokers', 'clientId', 'ssl']);
  });
});

describe('[3.6] tries that outlast the poll interval', () => {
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

  test('[3.6.1] tries that may take longer than Kafka lets a member go without polling are refused', async () => {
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

  test('[3.6.2] the poll interval of a consumer outlasts its tries; the defaults keep the library one', async () => {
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

describe('[3.7] failures of the cluster', () => {
  test('[3.7.1] a message too large, a full queue or a quota, and a timeout fail the call only, by the code of librdkafka', () => {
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

  test('[3.7.2] a consumer that cannot subscribe is disconnected before the error is thrown', async () => {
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

describe('[3.8] the health check and refused grants', () => {
  test('[3.8.1] the health check asks the cluster for its topics; refused credentials or grants are BrokerAuthenticationError', async () => {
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

describe('[3.9] what cannot crash or leak', () => {
  test('[3.9.1] a hook that throws while the partitions are told is logged; the process goes on', async () => {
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

  test('[3.9.2] an open whose admin client is refused disconnects the producer it connected', async () => {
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
