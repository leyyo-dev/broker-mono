import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, ServiceUnavailableError, tasks } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import '@leyyo/app-infra';
import { health } from '@leyyo/app-infra';
import {
  BrokerHost,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  BrokerTimeoutError,
  BrokerUnavailableError,
  brokers,
  Listener,
  listeners,
  OnEvent,
  Producer,
  Publish,
  published,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { FlakyBroker, RefusingBroker } from './fixtures/support.ts';

afterEach(async () => {
  vi.useRealTimers();
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  health.$testReset();
  config.$testReset();
});

describe('[7.1] health checks', () => {
  // Last: its listener and producer stay in the registry, bound to the broker `events`.
  test('[7.1.3] an optional broker that cannot open lets the start go on, fails fast, comes back and subscribes its listeners', async () => {
    vi.useFakeTimers();
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Listener({ broker: 'events', purpose: 'audit' })
    class AuditListener {
      @OnEvent('audits.entry-written')
      written(data: unknown): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    @Producer({ broker: 'events' })
    class AuditProducer {
      @Publish('audits.entry-written')
      written(data: unknown): Promise<void> {
        return published(data);
      }
    }
    const events = FlakyBroker.flaky('events').configure({}).optional().attach();
    events.failOpen = new BrokerUnavailableError({ broker: 'events', op: 'connect' });
    const host = new BrokerHost();
    await host.connect();
    assert.equal(listeners.list().length, 0);
    testMatch.like((await health.check()).components['broker-events'], {
      status: 'DOWN',
      critical: false,
      required: false,
      usedBy: [AuditProducer.name, AuditListener.name],
    });
    await assert.rejects(
      events.publish('audits.entry-written', { data: 1 }),
      BrokerUnavailableError,
    );
    events.failOpen = undefined;
    await vi.advanceTimersByTimeAsync(1000);
    assert.equal(connections.find('broker', 'events')?.isUp, true);
    assert.equal(listeners.list().length, 1);
    await events.publish('audits.entry-written', { data: 2 });
    await events.drain();
    testMatch.same(got, [2]);
    await host.close();
  });
});

describe('[7.2] tasks of leyyo run', () => {
  // After [7.1.3]: its listener and producer stay in the registry, bound to the broker `events`.
  test('[7.2.1] a task run opens the broker and declares the producers but subscribes no listener', async () => {
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Listener({ broker: 'events', purpose: 'report' })
    class ReportListener {
      @OnEvent('reports.report-made')
      made(data: unknown): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    assert.equal(ReportListener.name, 'ReportListener');
    const events = BrokerMemory.create('events').configure({}).attach();
    const declare = vi.spyOn(events, 'declare');
    tasks.$testRequest('broker.replay');
    try {
      const host = new BrokerHost();
      await host.connect();
      assert.equal(events.isConnected, true);
      testMatch.same(declare.mock.calls, testMatch.someOf([['audits.entry-written']]));
      assert.equal(listeners.list().length, 0);
      await events.publish('reports.report-made', { data: 1 });
      await events.drain();
      testMatch.same(got, []);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});

describe('[7.3] what a failed call tells of the broker', () => {
  // After [7.2.1]: its listeners stay in the registry, bound to the broker `events`.
  test('[7.3.1] a throttled, timed-out or too large publish fails that call only; the connection stays up', async () => {
    config.load({ sources: [testTool.source()] });
    const events = RefusingBroker.refusing('events').configure({}).optional().attach();
    const host = new BrokerHost();
    await host.connect();
    try {
      events.failSend = Object.assign(new Error('throttled'), { code: 'quota' });
      const busy = await events
        .publish('audits.entry-written', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(busy instanceof BrokerQuotaError);
      assert.equal(busy.params['$status'], 429);
      assert.ok(!(busy instanceof ServiceUnavailableError));
      events.failSend = Object.assign(new Error('timed out'), { code: 'timeout' });
      const late = await events
        .publish('audits.entry-written', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(late instanceof BrokerTimeoutError);
      assert.equal(late.params['$status'], 504);
      events.failSend = Object.assign(new Error('too large'), { code: 'size' });
      const big = await events
        .publish('audits.entry-written', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(big instanceof BrokerMessageTooLargeError);
      assert.equal(big.params['$status'], 413);
      assert.equal(connections.find('broker', 'events')?.isUp, true);
      events.failSend = new Error('connection reset');
      await assert.rejects(
        events.publish('audits.entry-written', { data: 1 }),
        BrokerUnavailableError,
      );
      assert.equal(connections.find('broker', 'events')?.isUp, false);
    } finally {
      await host.close();
    }
  });
});
