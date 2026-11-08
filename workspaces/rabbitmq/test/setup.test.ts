import { afterEach, describe, expect, it } from 'vitest';
import { config, ConfigLoadError, DeveloperError, envSource, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { BROKER_RABBITMQ_CONFIG, BrokerRabbitmq } from '@leyyo/broker-rabbitmq';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] the connection does not exist before connecting', () => {
    const broker = BrokerRabbitmq.create('early').configure({ url: 'amqp://localhost:1' }).attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(
      expect.objectContaining({ code: 'leyyo.broker.not-open' }) as DeveloperError,
    );
  });

  it('[3.1.2] connecting without the address of the config fails on the config', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const broker = BrokerRabbitmq.create('none').configure(BROKER_RABBITMQ_CONFIG).attach();
    await expect(broker.connect()).rejects.toBeInstanceOf(ConfigLoadError);
  });

  it('[3.1.3] each setup method is called once', () => {
    const setup = BrokerRabbitmq.create('twice').configure({ url: 'amqp://localhost' });
    expect(() => setup.configure({ url: 'amqp://other' })).toThrow(DeveloperError);
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached RabbitMQ broker is a `broker:rabbitmq`', () => {
    const broker = BrokerRabbitmq.create('typed').configure({ url: 'amqp://localhost' }).attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('rabbitmq');
  });
});

describe('[3.3] config', () => {
  it('[3.3.1] the main broker reads BROKER_RABBITMQ_*, another name its own keys', () => {
    process.env['BROKER_RABBITMQ_URL'] = 'amqp://a';
    process.env['BROKER_RABBITMQ_JOBS_URL'] = 'amqp://b';
    process.env['BROKER_RABBITMQ_JOBS_CONCURRENCY'] = '4';
    try {
      const main = BrokerRabbitmq.create().configure(BROKER_RABBITMQ_CONFIG).attach();
      const jobs = BrokerRabbitmq.create('jobs').configure(BROKER_RABBITMQ_CONFIG).attach();
      config.load({ sources: [envSource()] });
      expect(main.$leyyo.options().url).toBe('amqp://a');
      expect(jobs.$leyyo.options()).toMatchObject({ url: 'amqp://b', concurrency: 4 });
    } finally {
      delete process.env['BROKER_RABBITMQ_URL'];
      delete process.env['BROKER_RABBITMQ_JOBS_URL'];
      delete process.env['BROKER_RABBITMQ_JOBS_CONCURRENCY'];
    }
  });
});
