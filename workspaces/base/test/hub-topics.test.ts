import { afterAll, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, hub, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokerHubTopics } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

const source = testTool.source();

afterAll(async () => {
  await hub.stop();
  await testResets.$testRun();
});

describe('[12.1] domain topics of the hub', () => {
  test('[12.1.1] the needs of the hub are one broadcast consumer of the pod', async () => {
    config.load({ sources: [source] });
    const broker = BrokerMemory.create('topics').configure({}).attach();
    await broker.connect();
    hub.useTopics(brokerHubTopics('topics'));
    const heard: string[] = [];
    hub.need('entity', 'com.acme.brand.pair-changed', (data, key) => {
      heard.push(`${String(key)}:${JSON.stringify(data)}`);
    });
    await hub.start();
    testMatch.same(hub.topics, ['com.acme.brand.pair-changed']);
    await broker.publish('com.acme.brand.pair-changed', { key: 'b1', data: { id: 'b1' } });
    await vi.waitFor(() => {
      testMatch.same(heard, ['b1:{"id":"b1"}']);
    });
    await hub.stop();
    testMatch.same(hub.topics, []);
    await broker.close();
  });

  test('[12.1.2] a shared need is one consumer of the service; its failure comes again', async () => {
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
    await vi.waitFor(() => {
      assert.equal(tries, 2);
    });
    await hub.stop();
    await broker.close();
  });
});
