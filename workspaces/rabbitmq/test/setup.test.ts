import { afterEach, describe, expect, it } from 'vitest';
import { config, DeveloperError, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { RabbitMqBroker } from '@leyyo/broker-rabbitmq';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] the connection does not exist before connecting', () => {
    const broker = RabbitMqBroker.create('early').attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(DeveloperError);
  });

  it('[3.1.2] connecting without an address is a developer error', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const error = await RabbitMqBroker.create('none')
      .attach()
      .connect()
      .then(
        () => undefined,
        (e: unknown) => e,
      );
    expect((error as DeveloperError).code).toBe('leyyo.broker.rabbitmq.missing-url');
  });

  it('[3.1.3] each setup method is called once', () => {
    const setup = RabbitMqBroker.create('twice').rabbitmq({ url: 'amqp://localhost' });
    expect(() => setup.rabbitmq({ url: 'amqp://other' })).toThrow(DeveloperError);
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached RabbitMQ broker is a `broker:rabbitmq`', () => {
    const broker = RabbitMqBroker.create('typed').attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('rabbitmq');
  });
});
