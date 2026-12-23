import { testResets } from '@leyyo/core';
import type { BrokerBase } from './base.ts';

/**
 * Tells the host of the brokers attached after it opened the others (inside a bootstrap hook
 * that runs after it, or while the application runs), so they join the lifecycle too (record-39).
 * Internal to `@leyyo/broker`.
 */
export interface BrokerAttachWatch {
  /** Sets who is told of every broker attached from now on; the host, once it took its list. */
  watch(listener: (broker: BrokerBase) => void): void;
  /** Ends the watch; the host at shutdown. */
  unwatch(): void;
  /** Tells the listener of an attached broker; the pool calls it. Nothing without a listener. */
  added(broker: BrokerBase): void;
}

class BrokerAttachWatchImpl implements BrokerAttachWatch {
  private _listener: ((broker: BrokerBase) => void) | undefined;

  watch(listener: (broker: BrokerBase) => void): void {
    this._listener = listener;
  }

  unwatch(): void {
    this._listener = undefined;
  }

  added(broker: BrokerBase): void {
    this._listener?.(broker);
  }
}

/** The watch of the brokers attached after `BrokerHost` started. */
export const brokerAttachWatch: BrokerAttachWatch = new BrokerAttachWatchImpl();

// Back to the start in a test: a host of an earlier test never opens what a later one attaches.
testResets.register('leyyo.broker.attach-watch', () => {
  brokerAttachWatch.unwatch();
});
