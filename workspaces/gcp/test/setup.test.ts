import { afterEach, describe, expect, it, vi } from 'vitest';
import { config, DeveloperError, envSource, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { BROKER_GCP_CONFIG, BrokerGcp } from '@leyyo/broker-gcp';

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
