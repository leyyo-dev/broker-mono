import { afterEach, describe, expect, it, vi } from 'vitest';
import { config, DeveloperError, envSource, registry, Sealed, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { BROKER_AZURE_CONFIG, BrokerAzure, BrokerAzureConfig } from '@leyyo/broker-azure';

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
    config.load({ sources: [envSource({ env: {} })] });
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

describe('[3.5] receiving', () => {
  it('[3.5.1] a receive that fails is logged and tried again; the worker goes on', async () => {
    const broker = BrokerAzure.create('failing')
      .configure({ connectionString: 'Endpoint=sb://localhost/', sessions: false })
      .attach();
    let calls = 0;
    const got: string[] = [];
    const receiver = {
      receiveMessages: () => {
        calls++;
        if (calls === 1) {
          return Promise.reject(new Error('link detached'));
        }
        if (calls === 2) {
          return Promise.resolve([{ body: Buffer.from('"one"'), applicationProperties: {} }]);
        }
        return new Promise((resolve) =>
          setTimeout(() => {
            resolve([]);
          }, 20),
        );
      },
      completeMessage: () => Promise.resolve(),
      abandonMessage: () => Promise.resolve(),
      close: () => Promise.resolve(),
    };
    const fake = {
      messages: { createReceiver: () => receiver, close: () => Promise.resolve() },
      admin: { subscriptionExists: () => Promise.resolve(true) },
    };
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = fake;
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown): void => void unhandled.push(e);
    process.on('unhandledRejection', onUnhandled);
    try {
      const consumer = await inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: (_topic: string, message: { value: string }) => {
          got.push(message.value);
          return Promise.resolve();
        },
      });
      await vi.waitFor(() => {
        expect(got).toEqual(['"one"']);
      }, 5000);
      await consumer.stop();
    } finally {
      process.off('unhandledRejection', onUnhandled);
      inner._client = undefined;
    }
    expect(unhandled).toEqual([]);
  });
});

describe('[3.6] sealed fields', () => {
  it('[3.6.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerAzureConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    expect(sealed).toEqual(['adminConnectionString', 'connectionString', 'namespace', 'sessions']);
  });
});
