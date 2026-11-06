import { Injectable, OnBootstrap, OnShutdown } from '@leyyo/core';
import { listeners } from './listener.ts';
import { brokers, type BrokerPoolImpl } from './pool.ts';

// The pool with the methods the package uses itself.
const brokerPool = brokers as BrokerPoolImpl;

/**
 * Puts the brokers into the lifecycle: they open at bootstrap and close at shutdown.
 * Joins the application when the package is imported; never call it yourself.
 */
@Injectable()
export class BrokerHost {
  /**
   * Opens every attached broker, then subscribes the listeners.
   * @throws {DeveloperError} `leyyo.broker.not-attached` when a setup was never attached, and the
   * checks of `listeners.mount`.
   */
  @OnBootstrap()
  async connect(): Promise<void> {
    brokerPool.verify();
    await Promise.all(brokerPool.list().map((c) => c.connect()));
    await listeners.mount();
  }

  /** Stops the listeners, then closes every broker; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(): Promise<void> {
    await listeners.stop();
    await Promise.allSettled(brokerPool.list().map((c) => c.close()));
  }
}
