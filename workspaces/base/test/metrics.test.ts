import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { brokerMetrics, brokers } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

afterEach(async () => {
  brokerMetrics.$testReset();
  brokers.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('metrics', () => {
  test('[broker-t168] published and consumed messages are counted by how their handling ended', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const broker = BrokerMemory.create('main').configure({}).attach();
    await broker.connect();
    let calls = 0;
    await broker.subscribe({
      topics: 'orders.order-created',
      purpose: 'metrics',
      fromBeginning: true,
      retries: 1,
      retryDelayMs: 0,
      handler: () => {
        calls++;
        return calls === 1 ? Promise.reject(new Error('once')) : Promise.resolve();
      },
    });
    await broker.publishMany('orders.order-created', [{ data: 1 }, { data: 2 }]);
    await broker.drain();
    const labels = { connection: 'main', topic: 'orders.order-created' };
    testMatch.same(infra.metrics.get('broker_messages_published_total')?.calls, [
      { op: 'inc', labels, value: 2 },
    ]);
    testMatch.same(infra.metrics.get('broker_messages_consumed_total')?.calls, [
      { op: 'inc', labels: { ...labels, result: 'retried' }, value: 1 },
      { op: 'inc', labels: { ...labels, result: 'ok' }, value: 1 },
    ]);
    const durations = infra.metrics.get('broker_message_duration_seconds')?.calls ?? [];
    assert.equal(durations.length, 2);
    assert.ok(durations.every((c) => c.op === 'observe' && c.labels['topic'] === labels.topic));
    await broker.close();
  });
});
