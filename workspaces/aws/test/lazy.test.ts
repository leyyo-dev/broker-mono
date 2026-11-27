import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';

/** The SDK modules loaded so far. */
const loaded = vi.hoisted(() => new Set<string>());

// Stand-ins of the SDK modules that tell when they are loaded.
vi.mock('@aws-sdk/client-sns', () => {
  loaded.add('sns');
  return { ListTopicsCommand: () => undefined };
});
vi.mock('@aws-sdk/client-sqs', () => {
  loaded.add('sqs');
  return { ReceiveMessageCommand: () => undefined };
});

describe('the entries of the AWS driver', () => {
  test('[broker-t325] the main entry loads no SDK; the SDK comes from /sdk', async () => {
    const driver = await import('@leyyo/broker-aws');
    assert.equal(typeof driver.BrokerAws.create, 'function');
    assert.equal('sns' in driver, false);
    assert.deepEqual([...loaded], []);
    const sdk = await import('@leyyo/broker-aws/sdk');
    assert.equal(typeof sdk.sns.ListTopicsCommand, 'function');
    assert.equal(typeof sdk.sqs.ReceiveMessageCommand, 'function');
    assert.deepEqual([...loaded].sort(), ['sns', 'sqs']);
  });
});
