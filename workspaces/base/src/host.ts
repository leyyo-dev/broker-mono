import { Injectable, OnBootstrap, OnShutdown, packageGuard } from '@leyyo/core';
import { listeners } from './listener.ts';
import { brokerMetrics } from './metrics.ts';
import { brokers, type BrokerPoolImpl } from './pool.ts';
import { producers } from './producer.ts';

// The pool with the methods the package uses itself.
const brokerPool = brokers as BrokerPoolImpl;

// Names of the health checks registered so far; a check is registered once per process.
const checked = new Set<string>();

/**
 * Puts the brokers into the lifecycle: they open at bootstrap and close at shutdown.
 * When the application has imported `@leyyo/app-infra`, every broker gets a non-critical
 * health check, `broker-<name>`, and `brokerMetrics` measures the messages. Joins the application when the package is imported; never
 * call it yourself.
 */
@Injectable()
export class BrokerHost {
  /**
   * Opens every attached broker, declares the producers, then subscribes the listeners.
   * @throws {DeveloperError} the checks of `listeners.mount`.
   */
  @OnBootstrap()
  async connect(): Promise<void> {
    brokerPool.verify();
    await Promise.all(brokerPool.list().map((c) => c.connect()));
    await this._attachInfra();
    producers.declare();
    await listeners.mount();
  }

  /** Stops the listeners, then closes every broker; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(): Promise<void> {
    await listeners.stop();
    await Promise.allSettled(brokerPool.list().map((c) => c.close()));
  }

  /**
   * A check per broker and the metrics of `brokerMetrics`, when the application has imported
   * `@leyyo/app-infra`; it is never
   * loaded from here, so an application without it gets no infra endpoints.
   */
  private async _attachInfra(): Promise<void> {
    if (!packageGuard.has('@leyyo/app-infra')) {
      return;
    }
    const infra = await import('@leyyo/app-infra');
    brokerMetrics.attach(infra.metrics);
    for (const connection of brokerPool.list()) {
      const name = `broker-${connection.name}`;
      if (!checked.has(name)) {
        infra.health.register({ name, critical: false, check: () => connection.ping() });
        checked.add(name);
      }
    }
  }
}
