import { connections, type ConnectionDirection, Input, Output } from '@leyyo/core';
import {
  BrokerHost,
  brokerMetrics,
  brokers,
  BrokerSetup,
  BrokerUnavailableError,
  Listener,
  listeners,
  OnEvent,
  type BrokerSettings,
} from '@leyyo/broker';
import { BrokerMemory, type BrokerMemoryOptions } from '@leyyo/broker/testing';
import { dataSourceContractSuite } from '@leyyo/test/vitest';
import { FlakyBroker } from './fixtures/support.ts';

/** What the listener of the `listen` part got. */
const audits: string[] = [];

/** A memory broker of a driver that only publishes. */
class SendOnlyMemory extends BrokerMemory {
  static override direction: ConnectionDirection = 'outbound';

  static createSendOnly(name?: string): BrokerSetup<SendOnlyMemory, BrokerMemoryOptions> {
    return new BrokerSetup<SendOnlyMemory, BrokerMemoryOptions>(
      name,
      (settings, n) => new SendOnlyMemory(n, settings),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerMemoryOptions, BrokerMemoryOptions>,
  ) {
    super(name, settings);
  }
}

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
  listen: {
    define: (name) => {
      @Listener({ broker: name, purpose: 'audit' })
      class AuditListener {
        @OnEvent('audits.entry-written')
        @Input('string')
        @Output('undefined')
        written(data: string): Promise<void> {
          audits.push(data);
          return Promise.resolve();
        }
      }
      return AuditListener.name;
    },
    setup: (name, isListening) =>
      BrokerMemory.create(name).configure({ listeners: isListening, eager: false }),
    deliver: async (connection) => {
      const broker = connection as BrokerMemory;
      const before = audits.length;
      await broker.publish('audits.entry-written', { data: 'checked' });
      await broker.drain();
      return audits.length > before;
    },
    start: (name) => listeners.start(name),
    held: (name) => listeners.held(name),
    running: () => listeners.list().length,
    heldLine: 'listeners held back',
    sendOnly: (name) => SendOnlyMemory.createSendOnly(name).configure({}),
    reset: async () => {
      await listeners.stop();
      listeners.$testReset();
    },
  },
  reset: () => {
    connections.$testReset();
    brokerMetrics.$testReset(); // forgets its metrics; they are created again at their first use
  },
});
