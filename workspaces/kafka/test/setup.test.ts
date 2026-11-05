import { afterEach, describe, expect, it } from 'vitest';
import { config, DeveloperError, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { KafkaBroker } from '@leyyo/broker-kafka';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

describe('[3.1] setup without a cluster', () => {
  it('[3.1.1] the client does not exist before connecting', () => {
    const broker = KafkaBroker.create('early').attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(DeveloperError);
  });

  it('[3.1.2] connecting without brokers is a developer error', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const error = await KafkaBroker.create('none')
      .attach()
      .connect()
      .then(
        () => undefined,
        (e: unknown) => e,
      );
    expect((error as DeveloperError).code).toBe('leyyo.broker.kafka.missing-brokers');
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached Kafka broker is a `broker:kafka`', () => {
    const broker = KafkaBroker.create('typed').attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('kafka');
  });
});
