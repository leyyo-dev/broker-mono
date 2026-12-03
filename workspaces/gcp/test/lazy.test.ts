import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';

/** The SDK modules loaded so far. */
const loaded = vi.hoisted(() => new Set<string>());

// A stand-in of the SDK module that tells when it is loaded.
vi.mock('@google-cloud/pubsub', () => {
  loaded.add('pubsub');
  return { PubSub: () => undefined };
});

describe('the entries of the GCP driver', () => {
  test('[broker-t404] the main entry loads no library; the library comes from /sdk', async () => {
    const driver = await import('@leyyo/broker-gcp');
    assert.equal(typeof driver.BrokerGcp.create, 'function');
    assert.equal('pubsub' in driver, false);
    assert.deepEqual([...loaded], []);
    const sdk = await import('@leyyo/broker-gcp/sdk');
    assert.equal(typeof sdk.pubsub.PubSub, 'function');
    assert.deepEqual([...loaded], ['pubsub']);
  });
});
