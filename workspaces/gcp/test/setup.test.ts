import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { GooglePubSubBroker } from '@leyyo/broker-gcp';

afterEach(() => {
  brokers.$testReset();
});

describe('[3.1] setup without Google Cloud', () => {
  it('[3.1.1] the client does not exist before connecting', () => {
    const broker = GooglePubSubBroker.create('early').attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(DeveloperError);
  });

  it('[3.1.2] each setup method is called once', () => {
    const setup = GooglePubSubBroker.create('twice').gcp({ projectId: 'acme' });
    expect(() => setup.gcp({ projectId: 'other' })).toThrow(DeveloperError);
  });
});

describe('[3.2] names', () => {
  it('[3.2.1] a subscription is named after its group and topic', () => {
    expect(
      GooglePubSubBroker.subscriptionOf('orders-service.billing', 'orders.order-created'),
    ).toBe('orders-service.billing--orders.order-created');
  });

  it('[3.2.2] a long subscription name ends with a hash and stays within 255', () => {
    const name = GooglePubSubBroker.subscriptionOf(
      `svc.${'p'.repeat(200)}`,
      `a.${'b'.repeat(100)}`,
    );
    expect(name).toHaveLength(255);
    expect(name).toMatch(/-[0-9a-f]{8}$/);
  });
});

describe('[3.3] stereotype', () => {
  it('[3.3.1] an attached Pub/Sub broker is a `broker:gcp-pubsub`', () => {
    const broker = GooglePubSubBroker.create('typed').attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('gcp-pubsub');
  });
});
