import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';

/** The SDK modules loaded so far. */
const loaded = vi.hoisted(() => new Set<string>());

// A stand-in of the SDK module that tells when it is loaded.
vi.mock('@azure/service-bus', () => {
  loaded.add('service-bus');
  return { ServiceBusClient: () => undefined };
});

describe('the entries of the Azure driver', () => {
  test('[broker-t403] the main entry loads no library; the library comes from /sdk', async () => {
    const driver = await import('@leyyo/broker-azure');
    assert.equal(typeof driver.BrokerAzure.create, 'function');
    assert.equal('serviceBus' in driver, false);
    assert.deepEqual([...loaded], []);
    const sdk = await import('@leyyo/broker-azure/sdk');
    assert.equal(typeof sdk.serviceBus.ServiceBusClient, 'function');
    assert.deepEqual([...loaded], ['service-bus']);
  });
});
