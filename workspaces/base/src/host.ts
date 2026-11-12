import {
  connections,
  Injectable,
  type Connection,
  OnBootstrap,
  OnShutdown,
  packageGuard,
  tasks,
} from '@leyyo/core';
import type { BrokerBase } from './base.ts';
import { BrokerUnavailableError } from './errors/broker-unavailable.error.ts';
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
   * Opens every attached broker, declares the producers, then subscribes the listeners. A
   * required broker that fails stops the start; an optional one (`.optional()`) is tried again in
   * the background, and its listeners subscribe once it is back. In a task of `leyyo run` the
   * listeners are not mounted (`tasks.isTask`): the brokers open and the producers are declared,
   * so the task may publish, but nothing takes messages.
   * @throws {DeveloperError} the checks of `listeners.mount`.
   */
  @OnBootstrap()
  async connect(): Promise<void> {
    brokerPool.verify();
    await Promise.all(
      brokerPool.list().map((b) =>
        connections.open({
          area: 'broker',
          name: b.name,
          open: () => b.connect(),
          probe: () => this._probe(b),
          unavailable: () => new BrokerUnavailableError({ broker: b.name, op: 'down' }),
        }),
      ),
    );
    await this._attachInfra();
    producers.declare();
    if (!tasks.isTask) {
      await listeners.mount();
    }
  }

  /** Stops the listeners, then closes every broker; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(): Promise<void> {
    connections.stop('broker');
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
        infra.health.register({
          name,
          critical: false,
          ...this._connectionOf(connection.name),
          check: () => connection.ping(),
        });
        checked.add(name);
      }
    }
  }

  /**
   * Tells whether a broker known to be down is back; once it is, the listeners that waited for it
   * subscribe (not in a task of `leyyo run`).
   */
  private async _probe(broker: BrokerBase): Promise<void> {
    await (broker.isConnected ? broker.ping() : broker.connect());
    // Up before the listeners subscribe, or their calls would fail at once again.
    connections.find('broker', broker.name)?.report();
    if (!tasks.isTask) {
      await listeners.mountWaiting(broker.name);
    }
  }

  /** The state of a broker for its health check, once it was opened. */
  private _connectionOf(name: string): { connection?: Connection } {
    const connection = connections.find('broker', name);
    return connection === undefined ? {} : { connection };
  }
}
