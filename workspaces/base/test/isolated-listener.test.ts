import { afterEach, beforeEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  catalog,
  config,
  connections,
  findByFqn,
  isolated,
  lazyRecords,
  logger,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { BrokerHost, brokers, listeners } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

const FQN = 'broker-test.IsolatedReportListener';
const TOPIC = 'reports.isolated-requested';
const URL_OF = new URL('./fixtures/isolated/report.listener.ts', import.meta.url).href;
const DATA = { options: {}, methods: [{ member: 'requested', args: [TOPIC] }] };

beforeEach(() => {
  // Worker threads of the tests load the TypeScript sources of the packages, as this process does.
  isolated.$testUseExecArgv(['--conditions=@leyyo/broker-mono', '--import', 'tsx']);
});

afterEach(async () => {
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  config.$testReset();
  catalog.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** The record `leyyo extract` writes for the listener; `loads` counts imports on this thread. */
const register = (): { loads: number } => {
  const counter = { loads: 0 };
  lazyRecords.register({
    fqn: FQN,
    kind: 'listener',
    file: 'test/fixtures/isolated/report.listener.ts',
    data: DATA,
    hash: lazyRecords.hashOf('listener', DATA),
    load: () => {
      counter.loads++;
      return Promise.resolve();
    },
    url: URL_OF,
    isolated: true,
  });
  return counter;
};

/** A memory broker `main` and its host, started. */
const start = async (retries: number): Promise<{ main: BrokerMemory; host: BrokerHost }> => {
  config.load({ sources: [testTool.source()] });
  const main = BrokerMemory.create().configure({ retries, retryDelayMs: 1 }).attach();
  const host = new BrokerHost();
  await host.connect();
  return { main, host };
};

describe('a listener of @Lazy() @Isolated()', { timeout: 60_000 }, () => {
  test('[broker-t378] handles each message in a worker thread of its own with its context, never loading the class here', async () => {
    const counter = register();
    const lines = logger.$testCapture();
    const { main, host } = await start(0);
    try {
      const callerId = await asl.run('cron', async () => {
        await main.publish(TOPIC, { key: 'k-1', data: 'r-1' });
        return asl.correlationId;
      });
      await testTool.until(() => lines.some((l) => l.message === 'message handled'), {
        timeoutMs: 20_000,
      });
      const handled = lines.find((l) => l.message === 'message handled');
      assert.ok(handled?.fields !== undefined);
      testMatch.like(handled.fields, { data: 'r-1', isWorker: true, key: 'k-1' });
      // The worker thread ran the method in the context the broker opened for the message: the
      // correlation id of its publisher.
      assert.ok(callerId !== undefined);
      assert.equal(handled.fields['header'], callerId);
      assert.equal(handled.fields['correlationId'], callerId);
      assert.equal(handled.context?.correlationId, callerId);
      assert.equal(counter.loads, 0);
      assert.equal(findByFqn(FQN), undefined);
    } finally {
      await host.close();
    }
  });

  test('[broker-t379] an error of the method is revived as its class and fails the message to the dead letters', async () => {
    register();
    const lines = logger.$testCapture();
    const { main, host } = await start(0);
    try {
      await main.publish(TOPIC, { data: 'missing' });
      await testTool.until(() => (main.native.get(`${TOPIC}.dlq`) ?? []).length === 1, {
        timeoutMs: 20_000,
      });
      // The error of the worker thread, as its class, with its params and the worker's stack.
      const failed = lines.find((l) => l.message === 'a message goes to the dead letters');
      testMatch.like(failed?.error, {
        name: 'leyyo.core.NotFoundError',
        params: { entity: 'report', id: 'missing' },
      });
      assert.ok(failed?.error?.stack?.includes('<isolated worker>'));
    } finally {
      await host.close();
    }
  });

  test('[broker-t380] the stop of the listener aborts the signal of the worker thread', async () => {
    register();
    const lines = logger.$testCapture();
    const { main, host } = await start(0);
    try {
      await main.publish(TOPIC, { data: 'wait' });
      await testTool.until(() => lines.some((l) => l.message === 'message waits'), {
        timeoutMs: 20_000,
      });
      assert.equal(isolated.running, 1);
      await listeners.stop();
      await testTool.until(() => lines.some((l) => l.message === 'message aborted'), {
        timeoutMs: 20_000,
      });
      await testTool.until(() => isolated.running === 0, { timeoutMs: 20_000 });
      assert.equal(lines.filter((l) => l.message === 'message aborted').length, 1);
      // Stopped, not failed: it never went to the dead letters.
      assert.equal((main.native.get(`${TOPIC}.dlq`) ?? []).length, 0);
    } finally {
      await host.close();
    }
  });

  test('[broker-t636] a message whose handler ends its work after the stop is done, and the calls it makes are not cut', async () => {
    register();
    const lines = logger.$testCapture();
    const { main, host } = await start(0);
    try {
      await main.publish(TOPIC, { data: 'finish' });
      await testTool.until(() => lines.some((l) => l.message === 'message waits'), {
        timeoutMs: 20_000,
      });
      await listeners.stop();
      // The stop waited for the rest of the work.
      testMatch.like(lines.find((l) => l.message === 'message finished')?.fields, { isCut: false });
      assert.equal(lines.filter((l) => l.level === 'error').length, 0);
    } finally {
      await host.close();
    }
  });
});
