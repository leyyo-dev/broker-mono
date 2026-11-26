import {
  closing,
  type Connection,
  connections,
  containerOf,
  healthChecks,
  Injectable,
  OnBootstrap,
  OnShutdown,
  tasks,
} from '@leyyo/core';
import type { BrokerBase } from './base.ts';
import { BrokerUnavailableError } from './errors/broker-unavailable.error.ts';
import { listeners } from './listener.ts';
import { brokers } from './pool.ts';
import { producers } from './producer.ts';

// The pool with the methods the package uses itself.

/**
 * Puts the brokers into the lifecycle: they open at bootstrap and close at shutdown.
 * Every broker gets a non-critical health check, `broker-<name>`, through `healthChecks` of
 * `@leyyo/core`: the server answers its ping and every consumer of the pod is alive (a dead one
 * makes the check `DOWN`, so the service `DEGRADED`), with the consumers and their lag in its
 * details, and `brokerMetrics` measures the messages; both reach the endpoints once the
 * application plugs a health and metrics package into the core.
 * Joins the application when the package is imported; never call it yourself.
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
    brokers.$leyyo.verify();
    await Promise.all(
      brokers.list().map((b) =>
        connections.open({
          area: 'broker',
          name: b.name,
          open: () => b.connect(),
          probe: () => this._probe(b),
          unavailable: () => new BrokerUnavailableError({ broker: b.name, op: 'down' }),
        }),
      ),
    );
    this._registerChecks();
    // The handlers of the application this host runs in, not every class of the process.
    const container = containerOf(this);
    producers.declare(container);
    if (!tasks.isTask) {
      await listeners.mount({ container });
    }
  }

  /** Stops the listeners, then closes every broker; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(): Promise<void> {
    connections.stop('broker');
    await listeners.stop();
    // One failed close never stops the others, and it is logged, never swallowed.
    await Promise.all(
      brokers
        .list()
        .map((c) => closing.quietly(() => c.close(), { area: 'broker', connection: c.name })),
    );
  }

  /** A non-critical health check per broker, once per process. */
  private _registerChecks(): void {
    for (const connection of brokers.list()) {
      const name = `broker-${connection.name}`;
      if (!healthChecks.has(name)) {
        healthChecks.register({
          name,
          critical: false,
          ...this._connectionOf(connection.name),
          check: async (signal) => {
            await connection.ping();
            return this._consumersOf(connection, signal);
          },
        });
      }
    }
  }

  /**
   * The consumers of a broker for its check: `DOWN` when one is down, with every consumer in the
   * details; nothing (`UP`) when the pod has none.
   */
  private async _consumersOf(
    broker: BrokerBase,
    signal: AbortSignal,
  ): Promise<{ status: 'UP' | 'DOWN'; details: { consumers: unknown } } | undefined> {
    const consumers = await broker.consumers(signal);
    if (consumers.length === 0) {
      return undefined;
    }
    return {
      status: consumers.some((c) => c.status === 'down') ? 'DOWN' : 'UP',
      details: { consumers },
    };
  }

  /**
   * Tells whether a broker known to be down is back; once it is, the listeners that waited for it
   * subscribe (not in a task of `leyyo run`).
   */
  private async _probe(broker: BrokerBase): Promise<void> {
    await connections.probe(broker);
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
