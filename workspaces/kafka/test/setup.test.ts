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
