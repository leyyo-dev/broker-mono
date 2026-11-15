import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { MetricsService } from '@leyyo/app-infra';
import { brokerMetrics, brokers } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

afterEach(() => {
  brokerMetrics.$testReset();
  brokers.$testReset();
  config.$testReset();
});

describe('[9.1] metrics', () => {
  test('[9.1.1] published and consumed messages are counted by how their handling ended', async () => {
    config.load({ sources: [testTool.source()] });
    const service = new MetricsService();
    brokerMetrics.attach(service);
    brokerMetrics.attach(service);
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
    const text = await service.render();
    assert.ok(
      text.includes(
        'broker_messages_published_total{connection="main",topic="orders.order-created"} 2',
      ),
    );
    assert.ok(
      text.includes(
        'broker_messages_consumed_total{connection="main",topic="orders.order-created",result="retried"} 1',
      ),
    );
    assert.ok(
      text.includes(
        'broker_messages_consumed_total{connection="main",topic="orders.order-created",result="ok"} 1',
      ),
    );
    assert.ok(
      text.includes(
        'broker_message_duration_seconds_count{connection="main",topic="orders.order-created"} 2',
      ),
    );
    await broker.close();
  });
});
