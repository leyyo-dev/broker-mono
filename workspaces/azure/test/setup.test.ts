import { afterEach, describe, expect, it } from 'vitest';
import { config, DeveloperError, envSource, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { BROKER_AZURE_CONFIG, BrokerAzure } from '@leyyo/broker-azure';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

describe('[3.1] setup without Azure', () => {
  it('[3.1.1] the clients do not exist before connecting', () => {
    const broker = BrokerAzure.create('early').configure({}).attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(
      expect.objectContaining({ code: 'leyyo.broker.not-open' }) as DeveloperError,
    );
  });

  it('[3.1.2] connecting without a connection is a developer error', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const error = await BrokerAzure.create('none')
      .configure(BROKER_AZURE_CONFIG)
      .attach()
      .connect()
      .then(
        () => undefined,
        (e: unknown) => e,
      );
    expect((error as DeveloperError).code).toBe('leyyo.broker.azure.missing-connection');
  });

  it('[3.1.3] each setup method is called once', () => {
    const setup = BrokerAzure.create('twice').configure({ sessions: false });
    expect(() => setup.configure({ sessions: true })).toThrow(DeveloperError);
  });
});

describe('[3.2] names', () => {
  it('[3.2.1] a subscription is named after its group', () => {
    expect(BrokerAzure.subscriptionOf('orders-service.billing')).toBe('orders-service.billing');
  });

  it('[3.2.2] a long subscription name ends with a hash and stays within 50', () => {
    const name = BrokerAzure.subscriptionOf(`orders-service.billing.${'pod-'.repeat(10)}`);
    expect(name).toHaveLength(50);
    expect(name).toMatch(/-[0-9a-f]{8}$/);
  });
});

describe('[3.3] stereotype', () => {
  it('[3.3.1] an attached Service Bus broker is a `broker:azure-servicebus`', () => {
    const broker = BrokerAzure.create('typed').configure({}).attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('azure-servicebus');
  });
});

describe('[3.4] config', () => {
  it('[3.4.1] a named broker reads BROKER_AZURE_<NAME>_*', () => {
    process.env['BROKER_AZURE_ORDERS_CONNECTION_STRING'] = 'Endpoint=sb://x/';
    process.env['BROKER_AZURE_ORDERS_SESSIONS'] = 'false';
    try {
      const orders = BrokerAzure.create('orders').configure(BROKER_AZURE_CONFIG).attach();
      config.load({ sources: [envSource()] });
      expect(orders.$leyyo.options()).toMatchObject({
        connectionString: 'Endpoint=sb://x/',
        sessions: false,
      });
    } finally {
      delete process.env['BROKER_AZURE_ORDERS_CONNECTION_STRING'];
      delete process.env['BROKER_AZURE_ORDERS_SESSIONS'];
    }
  });
});
