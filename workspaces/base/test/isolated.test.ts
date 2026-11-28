import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  connections,
  DeveloperError,
  isolated,
  testResets,
  type IsolatedRunOptions,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { BrokerHost, brokers, type BrokerMessage } from '@leyyo/broker';
import type { RentalReport } from './fixtures/isolated/rental-report.ts';
import { openMemory } from './fixtures/support.ts';

afterEach(async () => {
  connections.$testReset();
  brokers.$testReset();
  await testResets.$testRun();
});

/** The worker loads the TypeScript sources, as the test process does. */
const OPTIONS: IsolatedRunOptions = {
  execArgv: ['--conditions=@leyyo/broker-mono', '--import', 'tsx'],
};
const report = isolated.entry<RentalReport>(
  'broker-test.RentalReport',
  new URL('./fixtures/isolated/rental-report.ts', import.meta.url),
);

describe('isolated workers', { timeout: 30_000 }, () => {
  test('[broker-t353] a publish in an isolated worker goes out on the main thread connection with the call context; its error comes back', async () => {
    const main = await openMemory();
    const host = new BrokerHost();
    await host.connect();
    const received: BrokerMessage[] = [];
    await main.subscribe({
      topics: 'rentals.bike-rented',
      purpose: 'isolated-test',
      handler: (message) => {
        received.push(message);
        return Promise.resolve();
      },
    });
    const { workerId, callerId } = await asl.run('cron', async () => ({
      workerId: await report.run('publish', ['b-7'], OPTIONS),
      callerId: asl.correlationId,
    }));
    assert.equal(workerId, callerId);
    await testTool.until(() => received.length === 1);
    const [message] = received;
    assert.deepEqual(message?.data, { bikeId: 'b-7' });
    assert.equal(message.key, 'b-7');
    assert.equal(message.headers['correlation-id'], callerId);

    const refused = await report.run('publishReserved', [], OPTIONS).then(
      () => undefined,
      (e: unknown) => e,
    );
    assert.ok(refused instanceof DeveloperError);
    assert.equal(refused.code, 'leyyo.broker.reserved-header');
    assert.match(refused.stack ?? '', /<isolated main thread> \(relay leyyo\.broker\.publish\)/);
    await host.close();
    assert.equal(isolated.relay.has('leyyo.broker.publish'), false);
  });
});
