import { afterEach, describe, expect, it } from 'vitest';
import {
  asl,
  config,
  ConfigLoadError,
  DeveloperError,
  envSource,
  registry,
  Sealed,
  stereotypes,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import {
  BROKER_KAFKA_CONFIG,
  BrokerKafka,
  BrokerKafkaConfig,
  kafkaCall,
} from '@leyyo/broker-kafka';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

describe('[3.1] setup without a cluster', () => {
  it('[3.1.1] the client does not exist before connecting', () => {
    const broker = BrokerKafka.create('early')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(
      expect.objectContaining({ code: 'leyyo.broker.not-open' }) as DeveloperError,
    );
  });

  it('[3.1.2] connecting without the brokers of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const broker = BrokerKafka.create('none').configure(BROKER_KAFKA_CONFIG).attach();
    await expect(broker.connect()).rejects.toBeInstanceOf(ConfigLoadError);
  });

  it('[3.1.3] an empty list of brokers is a developer error', async () => {
    const broker = BrokerKafka.create('empty').configure({ brokers: [] }).attach();
    await expect(broker.connect()).rejects.toMatchObject({
      code: 'leyyo.broker.kafka.missing-brokers',
    });
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached Kafka broker is a `broker:kafka`', () => {
    const broker = BrokerKafka.create('typed')
      .configure({ brokers: ['localhost:1'] })
      .attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('kafka');
  });
});

describe('[3.3] call fields', () => {
  it('[3.3.1] kafkaCall holds the partition and the offset of an event', async () => {
    await asl.$test({ kind: 'event' }, () => {
      kafkaCall.setAll({ partition: 2, offset: '40' });
      expect([kafkaCall.partition, kafkaCall.offset]).toEqual([2, '40']);
      return Promise.resolve();
    });
  });

  it('[3.3.2] kafkaCall is only for event contexts', async () => {
    await asl.$test({ kind: 'http' }, () => {
      expect(() => {
        kafkaCall.setAll({ partition: 0, offset: '0' });
      }).toThrow(DeveloperError);
      return Promise.resolve();
    });
  });
});

describe('[3.4] config', () => {
  it('[3.4.1] the main broker reads BROKER_KAFKA_*, another name its own keys', () => {
    process.env['BROKER_KAFKA_BROKERS'] = 'a:1;b:2';
    process.env['BROKER_KAFKA_EVENTS_BROKERS'] = 'c:3';
    process.env['BROKER_KAFKA_EVENTS_PARTITIONS'] = '1';
    try {
      const main = BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach();
      const events = BrokerKafka.create('events').configure(BROKER_KAFKA_CONFIG).attach();
      config.load({ sources: [envSource()] });
      expect(main.$leyyo.options().brokers).toEqual(['a:1', 'b:2']);
      expect(events.$leyyo.options()).toMatchObject({ brokers: ['c:3'], partitions: 1 });
    } finally {
      delete process.env['BROKER_KAFKA_BROKERS'];
      delete process.env['BROKER_KAFKA_EVENTS_BROKERS'];
      delete process.env['BROKER_KAFKA_EVENTS_PARTITIONS'];
    }
  });

  it('[3.4.2] the retries of the config are checked when they are read', () => {
    process.env['BROKER_KAFKA_BROKERS'] = 'a:1';
    process.env['BROKER_KAFKA_RETRIES'] = '-1';
    try {
      const main = BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach();
      config.load({ sources: [envSource()] });
      expect(() => main.$leyyo.options()).toThrow(
        expect.objectContaining({ code: 'leyyo.broker.invalid-options' }) as DeveloperError,
      );
    } finally {
      delete process.env['BROKER_KAFKA_BROKERS'];
      delete process.env['BROKER_KAFKA_RETRIES'];
    }
  });
});

describe('[3.5] sealed fields', () => {
  it('[3.5.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerKafkaConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    expect(sealed).toEqual(['brokers', 'clientId', 'ssl']);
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

  it('[3.6.1] tries that may take longer than Kafka lets a member go without polling are refused', async () => {
    const broker = BrokerKafka.create('evicted')
      .configure({ brokers: ['localhost:1'], retries: 100, handlerTimeoutMs: 3_600_000 })
      .attach();
    const settings = fakeKafka(broker);
    await expect(
      broker.subscribe({
        topics: 'orders.order-created',
        purpose: 'billing',
        handler: () => Promise.resolve(),
      }),
    ).rejects.toMatchObject({ code: 'leyyo.broker.kafka.handling-too-long' });
    expect(settings).toHaveLength(0);
  });

  it('[3.6.2] the poll interval of a consumer outlasts its tries; the defaults keep the library one', async () => {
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
    expect(settings[0]?.kafkaJS['rebalanceTimeout']).toBeUndefined();
    expect(settings[1]?.kafkaJS['rebalanceTimeout']).toBe(6 * 630_000 + 31_000 + 30_000);
    await plain.stop();
    await slow.stop();
  });
});
