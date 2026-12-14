// A listener of the call scope and the language of a call, through a message of the broker
// (common-1392): the unit tests of the call scope run without a broker.
import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { asl, callLanguage, Injectable, type CallScoped } from '@leyyo/core';
import { brokers, Listener, listeners, OnEvent } from '@leyyo/broker';
import { openMemory } from './fixtures/support.ts';

/** The instance and the language each message of the listener below ran with. */
const seen: { readonly instance: number; readonly language: string | undefined }[] = [];
let made = 0;
let released = 0;

@Listener({ purpose: 'per-message', retries: 0 })
@Injectable({ scope: 'call' })
class PerMessageListener implements CallScoped {
  private readonly _instance = ++made;

  complete(): void {
    // Nothing to finish.
  }

  fail(): void {
    // Nothing to undo.
  }

  release(): void {
    released += 1;
  }

  @OnEvent('calls.message-seen')
  seen(): Promise<void> {
    seen.push({ instance: this._instance, language: callLanguage.given });
    return Promise.resolve();
  }
}

afterEach(async () => {
  await listeners.stop();
  listeners.$testReset();
  brokers.$testReset();
  seen.length = 0;
  made = 0;
  released = 0;
});

describe('a message through a listener of the application', () => {
  test('[broker-t456] a listener of the call scope gets one instance per message', async () => {
    const broker = await openMemory();
    await listeners.mount({ listeners: [PerMessageListener] });
    for (const index of [1, 2, 3]) {
      await broker.publish('calls.message-seen', { data: index });
    }
    await broker.drain();
    await testTool.until(() => seen.length === 3);
    testMatch.same(new Set(seen.map((s) => s.instance)).size, 3);
    await testTool.until(() => released === 3);
  });

  test('[broker-t457] the language of the call that publishes is the language of the message, when the baggage is trusted', async () => {
    const broker = await openMemory(undefined, { isBaggageTrusted: true });
    await listeners.mount({ listeners: [PerMessageListener] });
    await asl.run('test', async () => {
      callLanguage.set('tr');
      await broker.publish('calls.message-seen', { data: 1 });
    });
    await broker.drain();
    await testTool.until(() => seen.length === 1);
    assert.equal(seen[0]?.language, 'tr');
  });
});
