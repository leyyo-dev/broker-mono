import { afterEach, describe, expect, it } from 'vitest';
import { config } from '@leyyo/core';
import '@leyyo/app-infra';
import { health } from '@leyyo/app-infra';
import { BrokerHost, brokers } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

afterEach(() => {
  brokers.$testReset();
  health.$testReset();
  config.$testReset();
});

describe('[7.1] health checks', () => {
  it('[7.1.1] every broker gets a non-critical check once @leyyo/app-infra is loaded', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const main = BrokerMemory.create('main').configure({}).attach();
    const host = new BrokerHost();
    await host.connect();
    expect((await health.check()).components['broker-main']).toMatchObject({
      status: 'UP',
      critical: false,
    });
    await main.close();
    await host.close();
  });
});
