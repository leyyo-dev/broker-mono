import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { Injectable, OnVerify, systemInfo, type AnyClass } from '@leyyo/core';
import {
  BrokerHost,
  brokers,
  Listener,
  listeners,
  OnEvent,
  Producer,
  Publish,
  published,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

import { RefusingBroker } from './fixtures/support.ts';

const heard: string[] = [];

@Listener({ purpose: 'first' })
class FirstListener {
  @OnEvent('scopes.first-seen')
  seen(): Promise<void> {
    heard.push('first');
    return Promise.resolve();
  }
}

@Listener({ purpose: 'second' })
class SecondListener {
  @OnEvent('scopes.first-seen')
  seen(): Promise<void> {
    heard.push('second');
    return Promise.resolve();
  }
}

// Loaded by the test file, but part of no application: its broker is never attached.
@Listener({ broker: 'elsewhere', purpose: 'stray' })
class StrayListener {
  @OnEvent('scopes.stray-seen')
  seen(): Promise<void> {
    heard.push('stray');
    return Promise.resolve();
  }
}

@Producer({ broker: 'elsewhere' })
class StrayProducer {
  @Publish('scopes.stray-sent')
  sent(data: unknown): Promise<void> {
    return published(data);
  }
}

afterEach(async () => {
  await listeners.stop();
  listeners.$testReset();
  brokers.$testReset();
  heard.length = 0;
});

/** Starts an application that sees only `classes`, on a fresh memory broker. */
async function start(...classes: AnyClass[]) {
  const broker = BrokerMemory.create().configure({}).attach();
  const lifecycle = testTool.lifecycle([BrokerHost, ...classes]);
  onTestFinished(async () => {
    await lifecycle.stop();
  });
  await lifecycle.start();
  return { broker, lifecycle };
}

describe('handlers of the application', () => {
  test('[broker-t420] a failed verification never starts decorated message delivery', async () => {
    const connection = BrokerMemory.create().configure({}).attach();
    let deliveries = 0;
    let verified = false;

    @Listener({ purpose: 'startup' })
    class EarlyConsumer {
      @OnEvent('scopes.early-startup')
      receive(): void {
        deliveries++;
      }
    }

    @Injectable()
    class FailingVerification {
      @OnVerify()
      async verify(): Promise<void> {
        await connection.publish('scopes.early-startup', { data: {} });
        await connection.drain();
        verified = true;
        throw new Error('injected verification failure');
      }
    }

    await assert.rejects(
      testTool.lifecycle([BrokerHost, EarlyConsumer, FailingVerification]).start(),
    );
    assert.equal(verified, true);
    assert.equal(deliveries, 0);
    assert.equal(connection.isConnected, false);
  });

  test('[broker-t419] stuck subscriptions and wire stops do not hold shutdown open', async () => {
    const connection = RefusingBroker.refusing().configure({}).attach();
    const lifecycle = testTool.lifecycle([BrokerHost, FirstListener]);
    const stopGate = Promise.withResolvers<undefined>();
    try {
      await lifecycle.start();
      await connection.subscribe({
        topics: 'scopes.manual',
        purpose: 'manual',
        handler: () => Promise.resolve(),
      });
      assert.equal(connection.running, 2);
      connection.stopGate = stopGate.promise;
      vi.useFakeTimers();

      const shutdown = lifecycle.stop({ deadlineMs: 180 });
      await vi.advanceTimersByTimeAsync(180);
      await shutdown;
      assert.equal(connection.isConnected, false);
      assert.equal(connection.running, 2);
    } finally {
      stopGate.resolve(undefined);
      vi.useRealTimers();
      await lifecycle.stop();
      await testTool.until(() => connection.running === 0);
    }
  });

  test('[broker-t93] listeners and producers loaded but not in the application are never started', async () => {
    assert.ok(StrayListener.name !== '' && StrayProducer.name !== '');
    await start(FirstListener);
    const service = systemInfo.serviceName ?? 'service';
    testMatch.same(
      listeners.list().map((s) => s.group),
      [`${service}.first`],
    );
  });

  test('[broker-t94] two applications in one process do not share their listeners', async () => {
    const first = await start(FirstListener);
    await first.broker.publish('scopes.first-seen', { data: {} });
    await first.broker.drain();
    await first.lifecycle.stop();
    await listeners.stop();
    brokers.$testReset();

    const second = await start(SecondListener);
    await second.broker.publish('scopes.first-seen', { data: {} });
    await second.broker.drain();
    testMatch.same(heard, ['first', 'second']);
  });
});
