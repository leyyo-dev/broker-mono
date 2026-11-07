import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { AwsSnsBroker } from '@leyyo/broker-aws';

afterEach(() => {
  brokers.$testReset();
});

describe('[3.1] setup without AWS', () => {
  it('[3.1.1] the clients do not exist before connecting', () => {
    const broker = AwsSnsBroker.create('early').attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(DeveloperError);
  });

  it('[3.1.2] each setup method is called once', () => {
    const setup = AwsSnsBroker.create('twice').aws({ region: 'eu-central-1' });
    expect(() => setup.aws({ region: 'us-east-1' })).toThrow(DeveloperError);
  });
});

describe('[3.2] names', () => {
  it('[3.2.1] topic and queue names use _ for the dots and end with .fifo by default', () => {
    expect(AwsSnsBroker.topicNameOf('orders.order-created.dlq')).toBe(
      'orders_order-created_dlq.fifo',
    );
    expect(AwsSnsBroker.queueNameOf('orders-service.billing', false)).toBe(
      'orders-service_billing',
    );
    expect(AwsSnsBroker.topicOf('orders_order-created_dlq.fifo')).toBe('orders.order-created.dlq');
  });

  it('[3.2.2] a long queue name ends with a hash and stays within 80', () => {
    const group = `orders-service.billing.${'pod-'.repeat(20)}x`;
    const name = AwsSnsBroker.queueNameOf(group);
    expect(name).toHaveLength(80);
    expect(name).toMatch(/_[0-9a-f]{8}\.fifo$/);
    expect(AwsSnsBroker.queueNameOf(group)).toBe(name);
  });
});

describe('[3.3] stereotype', () => {
  it('[3.3.1] an attached AWS broker is a `broker:aws-sns`', () => {
    const broker = AwsSnsBroker.create('typed').attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('aws-sns');
  });
});
