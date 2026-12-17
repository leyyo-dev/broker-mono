import { connections } from '@leyyo/core';
import { BrokerHost, brokerMetrics, brokers, BrokerUnavailableError } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { dataSourceContractSuite } from '@leyyo/test/vitest';
import { FlakyBroker } from './fixtures/support.ts';

/** A purpose of its own for every operation, so a broker tried again subscribes anew. */
let operations = 0;

dataSourceContractSuite(15, {
  area: 'broker',
  tech: 'memory',
  pool: brokers,
  // The contract opens every connection at bootstrap: the memory broker is eager by default; `lazy`
  // tests the open on the first use (dsr.3.8), the tests of lazy.test.ts what is the area's own.
  setup: (name) => FlakyBroker.flaky(name).configure({}),
  bare: (name) => BrokerMemory.create(name),
  host: () => new BrokerHost(),
  // A message published and consumed, so both the counters and the durations are measured.
  // Every connection of the suite comes from `setup`, so it is a FlakyBroker.
  operate: async (connection) => {
    const broker = connection as FlakyBroker;
    operations++;
    await broker.subscribe({
      topics: 'contracts.contract-checked',
      purpose: `contract-${String(operations)}`,
      fromBeginning: true,
      handler: () => Promise.resolve(),
    });
    await broker.publish('contracts.contract-checked', { data: operations });
    await broker.drain();
  },
  unavailable: BrokerUnavailableError,
  failOpen: (connection, isFailing) => {
    const broker = connection as FlakyBroker;
    broker.failOpen = isFailing
      ? new BrokerUnavailableError({ connection: broker.name, driver: broker.tech, op: 'connect' })
      : undefined;
  },
  drop: (connection, isDropped) => {
    (connection as FlakyBroker).isDropped = isDropped;
  },
  infra: true,
  lazy: {
    setup: (name) => FlakyBroker.flaky(name).configure({ eager: false }),
    native: (connection) => (connection as FlakyBroker).native,
    hold: (connection) => {
      let release = (): void => undefined;
      (connection as FlakyBroker).openGate = new Promise((resolve) => {
        release = resolve;
      });
      return () => {
        release();
      };
    },
  },
  reset: () => {
    connections.$testReset();
    brokerMetrics.$testReset(); // forgets its metrics; they are created again at their first use
  },
});
