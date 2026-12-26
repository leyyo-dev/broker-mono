import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, developerWarnings, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { BrokerMemory } from '@leyyo/broker/testing';

afterEach(async () => {
  vi.unstubAllEnvs();
  await testResets.$testRun();
});

function warnings(): () => [string, unknown][] {
  const warned = vi.spyOn(developerWarnings, 'warn');
  onTestFinished(() => {
    warned.mockRestore();
  });
  return () =>
    warned.mock.calls
      .filter((c) => c[0].startsWith('leyyo.broker.memory'))
      .map((c) => [c[0], c[2]?.['reason']]);
}

describe('a memory broker outside tests', () => {
  test('[broker-t640] outside development and test it opens only with a reason, of its option or of BROKER_MEMORY_REASON, and warns with it; development warns, test says nothing', async () => {
    const warned = warnings();
    await BrokerMemory.create('quiet').configure({}).attach().connect();
    assert.deepEqual(warned(), []);

    vi.stubEnv('DEPLOY_ENV', 'development');
    await BrokerMemory.create('local').configure({}).attach().connect();
    assert.deepEqual(warned(), [['leyyo.broker.memory', undefined]]);

    vi.stubEnv('DEPLOY_ENV', 'production');
    config.load({ sources: [testTool.source({})] });
    onTestFinished(() => {
      config.$testReset();
    });
    const refused = BrokerMemory.create('refused').configure({}).attach();
    await assert.rejects(
      refused.connect(),
      testMatch.error({ code: 'leyyo.broker.memory.refused' }),
    );
    assert.equal(refused.isConnected, false);
    await BrokerMemory.create('stated')
      .configure({ memory: { reason: 'a demo' } })
      .attach()
      .connect();

    config.$testReset();
    config.load({ sources: [testTool.source({ BROKER_MEMORY_REASON: 'one process' })] });
    // An empty text of the option never hides the variable.
    await BrokerMemory.create('variable')
      .configure({ memory: { reason: ' ' } })
      .attach()
      .connect();
    assert.deepEqual(warned().slice(1), [
      ['leyyo.broker.memory.exception', 'a demo'],
      ['leyyo.broker.memory.exception', 'one process'],
    ]);
  });
});
