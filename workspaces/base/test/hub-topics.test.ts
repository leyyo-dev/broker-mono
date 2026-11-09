import { afterAll, describe, expect, it } from 'vitest';
import { config, hub, testResets, type ConfigSource } from '@leyyo/core';
import { brokerHubTopics } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

const source: ConfigSource = { name: 'test', keys: () => [], get: () => undefined };

const wait = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

afterAll(async () => {
  await hub.stop();
  await testResets.$testRun();
});

describe('[12.1] domain topics of the hub', () => {
  it('[12.1.1] the needs of the hub are one broadcast consumer of the pod', async () => {
    config.load({ sources: [source] });
    const broker = BrokerMemory.create('topics').configure({}).attach();
    await broker.connect();
    hub.useTopics(brokerHubTopics('topics'));
    const heard: string[] = [];
    hub.need('entity', 'com.acme.brand.pair-changed', (data, key) => {
      heard.push(`${String(key)}:${JSON.stringify(data)}`);
    });
    await hub.start();
    expect(hub.topics).toEqual(['com.acme.brand.pair-changed']);
    await broker.publish('com.acme.brand.pair-changed', { key: 'b1', data: { id: 'b1' } });
    for (let i = 0; i < 50 && heard.length === 0; i++) {
      await wait(10);
    }
    expect(heard).toEqual(['b1:{"id":"b1"}']);
    await hub.stop();
    expect(hub.topics).toEqual([]);
    await broker.close();
  });

  it('[12.1.2] a shared need is one consumer of the service; its failure comes again', async () => {
    const broker = BrokerMemory.create('shared-topics')
      .configure({ retries: 1, retryDelayMs: 1 })
      .attach();
    await broker.connect();
    hub.$testReset();
    hub.useTopics(brokerHubTopics(broker));
    let tries = 0;
    hub.need(
      'entity',
      'com.acme.brand.portion-changed',
      () => {
        tries += 1;
        if (tries === 1) {
          throw new Error('database down');
        }
      },
      { mode: 'shared' },
    );
    await hub.start();
    await broker.publish('com.acme.brand.portion-changed', { data: { id: 'b1' } });
    for (let i = 0; i < 50 && tries < 2; i++) {
      await wait(10);
    }
    expect(tries).toBe(2);
    await hub.stop();
    await broker.close();
  });
});
