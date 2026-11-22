import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { systemInfo, type AnyClass } from '@leyyo/core';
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
