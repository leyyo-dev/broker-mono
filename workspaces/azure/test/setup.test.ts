import { afterEach, describe, expect, it } from 'vitest';
import { config, DeveloperError, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { AzureServiceBusBroker } from '@leyyo/broker-azure';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

describe('[3.1] setup without Azure', () => {
  it('[3.1.1] the clients do not exist before connecting', () => {
    const broker = AzureServiceBusBroker.create('early').attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(DeveloperError);
  });

  it('[3.1.2] connecting without a connection is a developer error', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const error = await AzureServiceBusBroker.create('none')
      .attach()
      .connect()
      .then(
        () => undefined,
        (e: unknown) => e,
      );
    expect((error as DeveloperError).code).toBe('leyyo.broker.azure.missing-connection');
  });

  it('[3.1.3] each setup method is called once', () => {
    const setup = AzureServiceBusBroker.create('twice').azure({ sessions: false });
    expect(() => setup.azure({ sessions: true })).toThrow(DeveloperError);
  });
});

describe('[3.2] names', () => {
  it('[3.2.1] a subscription is named after its group', () => {
    expect(AzureServiceBusBroker.subscriptionOf('orders-service.billing')).toBe(
      'orders-service.billing',
    );
  });

  it('[3.2.2] a long subscription name ends with a hash and stays within 50', () => {
    const name = AzureServiceBusBroker.subscriptionOf(
      `orders-service.billing.${'pod-'.repeat(10)}`,
    );
    expect(name).toHaveLength(50);
    expect(name).toMatch(/-[0-9a-f]{8}$/);
  });
});

describe('[3.3] stereotype', () => {
  it('[3.3.1] an attached Service Bus broker is a `broker:azure-servicebus`', () => {
    const broker = AzureServiceBusBroker.create('typed').attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('azure-servicebus');
  });
});
