import { afterEach, describe, expect, it, vi } from 'vitest';
import { config, DeveloperError, envSource, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { BROKER_AWS_CONFIG, BrokerAws } from '@leyyo/broker-aws';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('[3.1] setup without AWS', () => {
  it('[3.1.1] the clients do not exist before connecting', () => {
    const broker = BrokerAws.create('early').configure({}).attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(
      expect.objectContaining({ code: 'leyyo.broker.not-open' }) as DeveloperError,
    );
  });

  it('[3.1.2] each setup method is called once', () => {
    const setup = BrokerAws.create('twice').configure({ region: 'eu-central-1' });
    expect(() => setup.configure({ region: 'us-east-1' })).toThrow(DeveloperError);
  });
});

describe('[3.2] names', () => {
  it('[3.2.1] topic and queue names use _ for the dots and end with .fifo by default', () => {
    expect(BrokerAws.topicNameOf('orders.order-created.dlq')).toBe('orders_order-created_dlq.fifo');
    expect(BrokerAws.queueNameOf('orders-service.billing', false)).toBe('orders-service_billing');
    expect(BrokerAws.topicOf('orders_order-created_dlq.fifo')).toBe('orders.order-created.dlq');
  });

  it('[3.2.2] a long queue name ends with a hash and stays within 80', () => {
    const group = `orders-service.billing.${'pod-'.repeat(20)}x`;
    const name = BrokerAws.queueNameOf(group);
    expect(name).toHaveLength(80);
    expect(name).toMatch(/_[0-9a-f]{8}\.fifo$/);
    expect(BrokerAws.queueNameOf(group)).toBe(name);
  });
});

describe('[3.3] stereotype', () => {
  it('[3.3.1] an attached AWS broker is a `broker:aws-sns`', () => {
    const broker = BrokerAws.create('typed').configure({}).attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('aws-sns');
  });
});

describe('[3.4] config', () => {
  it('[3.4.1] BROKER_AWS_* wins over the SDK variables, which are aliases', () => {
    // The key itself would win over its alias.
    vi.stubEnv('BROKER_AWS_ENDPOINT', undefined);
    vi.stubEnv('AWS_REGION', 'eu-west-1');
    vi.stubEnv('AWS_ENDPOINT_URL', 'http://aws:4566');
    vi.stubEnv('BROKER_AWS_REGION', 'eu-central-1');
    vi.stubEnv('BROKER_AWS_FIFO', 'false');
    const main = BrokerAws.create().configure(BROKER_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(main.$leyyo.options()).toMatchObject({
      region: 'eu-central-1',
      endpoint: 'http://aws:4566',
      fifo: false,
    });
  });
});
