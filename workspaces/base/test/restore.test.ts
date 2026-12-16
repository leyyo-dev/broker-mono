import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, Input, logger, Output, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  BrokerAuthenticationError,
  BrokerHost,
  BrokerUnavailableError,
  brokers,
  Listener,
  listeners,
  OnEvent,
} from '@leyyo/broker';
import { FlakyBroker } from './fixtures/support.ts';

afterEach(async () => {
  vi.useRealTimers();
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('listeners of an optional broker that comes back', () => {
  test('[broker-t370] a listener that fails to subscribe with another error than 503 keeps waiting, is tried again with backoff and then receives; the check is DOWN meanwhile', async () => {
    vi.useFakeTimers();
    logger.$testCapture();
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Listener({ broker: 'events', purpose: 'audit' })
    class AuditListener {
      @OnEvent('audits.entry-written')
      @Input('number')
      @Output('undefined')
      written(data: number): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    const infra = testTool.infra();
    const events = FlakyBroker.flaky('events').configure({}).optional().attach();
    events.failOpen = new BrokerUnavailableError({ connection: 'events', op: 'connect' });
    const host = new BrokerHost();
    try {
      await host.connect();
      testMatch.same(listeners.waiting('events'), [AuditListener.name]);
      const check = infra.checks.get('broker-events');
      assert.ok(check !== undefined);
      // Back, but the first subscribe is refused with an error that is not a 503.
      events.failOpen = undefined;
      events.failConsume = new BrokerAuthenticationError({ connection: 'events', op: 'subscribe' });
      await vi.advanceTimersByTimeAsync(1000);
      const connection = connections.find('broker', 'events');
      assert.equal(connection?.isUp, true);
      assert.equal(connection.isRestoring, true);
      assert.equal(listeners.list().length, 0);
      testMatch.same(listeners.waiting('events'), [AuditListener.name]);
      testMatch.like(await check.check(new AbortController().signal), {
        status: 'DOWN',
        details: { waiting: [AuditListener.name], connection: 'restoring' },
      });
      // Still refused at the next run: kept, never dropped.
      await vi.advanceTimersByTimeAsync(1000);
      testMatch.same(listeners.waiting('events'), [AuditListener.name]);
      events.failConsume = undefined;
      await vi.advanceTimersByTimeAsync(4000);
      assert.equal(connection.isRestoring, false);
      testMatch.same(listeners.waiting('events'), []);
      assert.equal(listeners.list().length, 1);
      await events.publish('audits.entry-written', { data: 7 });
      await events.drain();
      testMatch.same(got, [7]);
      testMatch.like(await check.check(new AbortController().signal), { status: 'UP' });
    } finally {
      await host.close();
    }
  });
});
