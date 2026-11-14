import { connections } from '@leyyo/core';
import '@leyyo/app-infra';
import { health, metrics, MetricsService } from '@leyyo/app-infra';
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
      ? new BrokerUnavailableError({ broker: broker.name, op: 'connect' })
      : undefined;
  },
  health,
  metrics: {
    service: () => new MetricsService(),
    attach: (service) => {
      brokerMetrics.attach(service);
    },
    render: (service) => service.render(),
  },
  reset: () => {
    connections.$testReset();
    health.$testReset();
    brokerMetrics.$testReset();
    // The host attaches the metrics to the service of the process; a new attach needs it empty.
    metrics.registry.clear();
  },
});
