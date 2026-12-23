import { afterEach } from 'vitest';
import { cache } from '@leyyo/cache';
import { CacheMemory } from '@leyyo/cache/testing';
import { ledgerSuite } from '@leyyo/broker-testing';
import { createCacheEventLedger, createMemoryEventLedger } from '../src/event-ledger.ts';

// The contract of the inbox (broker-503) on the two ledgers the base makes itself.

afterEach(() => {
  cache.$testReset();
});

ledgerSuite('memory', () => Promise.resolve({ ledger: createMemoryEventLedger() }));

let count = 0;

// The cache keeps whole seconds, so the suite lets a second pass.
ledgerSuite(
  'a cache connection',
  async () => {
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
