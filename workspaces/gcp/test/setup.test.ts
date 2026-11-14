import { afterEach, describe, expect, it, vi } from 'vitest';
import { config, DeveloperError, envSource, registry, Sealed, stereotypes } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import { BROKER_GCP_CONFIG, BrokerGcp, BrokerGcpConfig } from '@leyyo/broker-gcp';

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('[3.1] setup without Google Cloud', () => {
  it('[3.1.1] the client does not exist before connecting', () => {
    const broker = BrokerGcp.create('early').configure({}).attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(
      expect.objectContaining({ code: 'leyyo.broker.not-open' }) as DeveloperError,
    );
  });

  it('[3.1.2] each setup method is called once', () => {
    const setup = BrokerGcp.create('twice').configure({ projectId: 'acme' });
    expect(() => setup.configure({ projectId: 'other' })).toThrow(DeveloperError);
  });
});

describe('[3.2] names', () => {
  it('[3.2.1] a subscription is named after its group and topic', () => {
    expect(BrokerGcp.subscriptionOf('orders-service.billing', 'orders.order-created')).toBe(
      'orders-service.billing--orders.order-created',
    );
  });

  it('[3.2.2] a long subscription name ends with a hash and stays within 255', () => {
    const name = BrokerGcp.subscriptionOf(`svc.${'p'.repeat(200)}`, `a.${'b'.repeat(100)}`);
    expect(name).toHaveLength(255);
    expect(name).toMatch(/-[0-9a-f]{8}$/);
  });
});

describe('[3.3] stereotype', () => {
  it('[3.3.1] an attached Pub/Sub broker is a `broker:gcp-pubsub`', () => {
    const broker = BrokerGcp.create('typed').configure({}).attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('gcp-pubsub');
  });
});

describe('[3.4] config', () => {
  it('[3.4.1] the client variables are aliases of BROKER_GCP_*', () => {
    // The key itself would win over its alias.
    vi.stubEnv('BROKER_GCP_EMULATOR_HOST', undefined);
    vi.stubEnv('GOOGLE_CLOUD_PROJECT', 'from-alias');
    vi.stubEnv('PUBSUB_EMULATOR_HOST', 'localhost:1');
    vi.stubEnv('BROKER_GCP_PROJECT_ID', 'acme');
    const main = BrokerGcp.create().configure(BROKER_GCP_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(main.$leyyo.options()).toMatchObject({
      projectId: 'acme',
      emulatorHost: 'localhost:1',
    });
  });
});

describe('[3.5] stopping', () => {
  it('[3.5.1] a stop lets the message in hand finish and acknowledges it, never hands it out again', async () => {
    const broker = BrokerGcp.create('stopping').configure({ projectId: 'local' }).attach();
    const events = new Map<string, (value: unknown) => void>();
    const acks: string[] = [];
    let closeOptions: { behavior?: string } | undefined;
    let isHandled = false;
    const subscription = {
      on: (event: string, listener: (value: unknown) => void) => {
        events.set(event, listener);
      },
      // Like the library: NACK (its default) gives back what is in hand, WAIT waits for it.
      close: async () => {
        if (closeOptions?.behavior !== 'WAIT') {
          acks.push(isHandled ? 'ack' : 'nack');
          return;
        }
        await vi.waitFor(() => {
          expect(isHandled).toBe(true);
        });
      },
    };
    const inner = broker as unknown as {
      _client: unknown;
      consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = {
      createSubscription: () => Promise.resolve(),
      subscription: (_name: string, options: { closeOptions?: { behavior?: string } }) => {
        closeOptions = options.closeOptions;
        return subscription;
      },
    };
    try {
      const consumer = await inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: async () => {
          await testTool.settle(50);
          isHandled = true;
        },
      });
      events.get('message')?.({
        id: '1',
        attributes: {},
        data: Buffer.from('1'),
        ack: () => void acks.push('ack'),
        nack: () => void acks.push('nack'),
      });
      await consumer.stop();
    } finally {
      inner._client = undefined;
    }
    expect(closeOptions?.behavior).toBe('WAIT');
    expect(acks).toEqual(['ack']);
  });
});

describe('[3.6] sealed fields', () => {
  it('[3.6.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerGcpConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    expect(sealed).toEqual(['emulatorHost', 'ordering', 'projectId']);
  });
});
