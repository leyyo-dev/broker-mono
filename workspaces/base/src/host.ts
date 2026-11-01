import { Injectable, OnBootstrap, OnShutdown } from '@leyyo/core';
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
   * Opens every attached broker.
   * @throws {DeveloperError} `leyyo.broker.not-attached` when a setup was never attached.
   */
  @OnBootstrap()
  async connect(): Promise<void> {
    brokerPool.verify();
    await Promise.all(brokerPool.list().map((c) => c.connect()));
  }

  /** Closes every broker; one that fails to close does not keep the others open. */
  @OnShutdown()
  async close(): Promise<void> {
    await Promise.allSettled(brokerPool.list().map((c) => c.close()));
  }
}
