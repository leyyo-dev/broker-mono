import { afterEach, describe } from 'vitest';
import { cache } from '@leyyo/cache';
import { CacheMemory } from '@leyyo/cache/testing';
import { brokerEventLedgers } from '@leyyo/broker';
import { ledgerSuite } from '@leyyo/broker-testing';

// The factory of the cache ledger is internal: its suite runs on the sources only (see
// CONTRIBUTING.md).
const IS_DIST = process.env['LEYYO_TEST_MODE'] === 'dist';

// The contract of the inbox (broker-503) on the two ledgers the base makes itself.

afterEach(() => {
  cache.$testReset();
});

let count = 0;

// A memory ledger by the public API, under a broker name of its own.
ledgerSuite('memory', () =>
  Promise.resolve({ ledger: brokerEventLedgers.attachMemory(`ledger-${String(++count)}`) }),
);

// The cache keeps whole seconds, so the suite lets a second pass.
describe.skipIf(IS_DIST)('the cache ledger', () => {
  ledgerSuite(
    'a cache connection',
    async () => {
      const { createCacheEventLedger } = await import('../src/event-ledger.ts');
      const events = CacheMemory.create(`events-${String(++count)}`)
        .configure({})
        .attach();
      await events.connect();
      return {
        ledger: await createCacheEventLedger('main', events.name, 'memory'),
        dispose: () => events.close(),
      };
    },
    { passMs: 1000 },
  );
});
