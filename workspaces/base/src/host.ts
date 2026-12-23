import {
  closing,
  type Connection,
  connections,
  type ConnectionSpec,
  containerOf,
  healthChecks,
  type HookCall,
  Injectable,
  logger,
  OnBootstrap,
  OnServe,
  OnShutdown,
  tasks,
  timeLimits,
} from '@leyyo/core';
import type { BrokerBase } from './base.ts';
import { BrokerUnavailableError } from './errors/broker-unavailable.error.ts';
import { listeners } from './listener.ts';
import { brokerPayloadChecks } from './payload-check.ts';
import { brokers } from './pool.ts';
import { producers } from './producer.ts';
import { brokerRelay } from './relay.ts';

const log = logger.named('leyyo.broker.BrokerHost');
const DEFAULT_SHUTDOWN_MS = 10_000;

/**
 * Puts the brokers into the lifecycle: a broker with a listener (or an eager one) opens at
 * bootstrap, any other on its first publish; all close at shutdown.
 * Every broker gets a non-critical health check, `broker-<name>`, through `healthChecks` of
 * `@leyyo/core`: the server answers its ping and every consumer of the pod is alive (a dead one
 * makes the check `DOWN`, so the service `DEGRADED`), with the consumers and their lag in its
 * details, and `brokerMetrics` measures the messages; both reach the endpoints once the
 * application plugs a health and metrics package into the core.
 * Joins the application when the package is imported; never call it yourself.
 */
@Injectable()
export class BrokerHost {
  /** Removes the main thread's side of the relays of isolated workers. */
  private _unserve: (() => void) | undefined;

  /** Starts the host explicitly outside the application lifecycle. */
  async connect(): Promise<void> {
    await this.bootstrap();
    await this.activate();
  }

  /**
   * Reads the config of every attached broker (a wrong config stops the start, opened or not),
   * prepares the listeners, opens the brokers a listener uses and the eager ones
   * (`.configure({ eager: true })`, `BROKER_<DRIVER>_EAGER`, `BROKER_EAGER`), declares the
   * producers. The serve hook subscribes the listeners after startup checks. Any other broker opens on its first publish (its
   * driver loads its library then), and its health check is `UP` until then. A required broker that
   * fails stops the start; an optional one (`.optional()`) is tried again in the background, and
   * its listeners subscribe once it is back (the restore of its connection, run again with backoff
   * while one of them fails; a developer error drops it; its check is `DOWN` meanwhile). In a task
   * of `leyyo run` the listeners are not mounted (`tasks.isTask`): the producers are declared and
   * the task may publish, but nothing takes messages. It also registers the main thread's side of
   * the relays of isolated workers (`isolated.relay` of `@leyyo/core`): `leyyo.broker.publish`,
   * `leyyo.broker.ensure-topics` and `leyyo.broker.replay`; in an isolated worker it does nothing:
   * the worker opens no broker, mounts no listener, and its broker calls go to the main thread.
   * @throws {DeveloperError} `leyyo.broker.eager-request` for `BROKER_EAGER=true` on a broker of
   * the request scope, and the checks of `listeners.prepare` (`leyyo.broker.request-inbound`).
   */
  @OnBootstrap()
  async bootstrap(): Promise<void> {
    if (brokerRelay.isActive) {
      // An isolated worker opens no broker and mounts no listener: its publishes go to the main
      // thread's connections (common-1463).
      return;
    }
    this._unserve?.();
    this._unserve = brokerRelay.serve((name) => brokers.get(name));
    brokers.$leyyo.verify();
    const list = brokers.list();
    // Read and checked at start, also for a broker that opens later.
    list.forEach((b) => b.$leyyo.options());
    const specs = list.map((b) => this._specOf(b));
    specs.forEach((s) => connections.register(s));
    // The handlers of the application this host runs in, not every class of the process.
    const container = containerOf(this);
    // The listeners first: they decide which brokers open at start.
    if (!tasks.isTask) {
      listeners.prepare({ container });
    }
    await connections.startAll(specs);
    this._registerChecks();
    producers.declare(container);
    if (!tasks.isTask) {
      // The payload checks learn of the events before the first publish (broker-11); a task
      // (`leyyo run`) registers nothing.
      const events = producers.events(container);
      for (const name of brokerPayloadChecks.names()) {
        await brokerPayloadChecks.find(name)?.prepare?.(events.filter((e) => e.broker === name));
      }
    }
  }

  /** Starts delivery after startup verification. Subscription failures still fail startup. */
  @OnServe()
  async activate(
    call?: HookCall & { readonly activationOutcome?: Promise<boolean> },
  ): Promise<void> {
    if (!brokerRelay.isActive && !tasks.isTask) {
      const outcome = call?.activationOutcome;
      await listeners.mount({
        container: containerOf(this),
        ...(outcome === undefined ? {} : { activationOutcome: outcome }),
      });
    }
  }

  /** Stops the listeners, then closes every broker; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(call?: HookCall): Promise<void> {
    this._unserve?.();
    this._unserve = undefined;
    connections.stop('broker');
    const phaseMs = Math.floor((call?.timeoutMs ?? DEFAULT_SHUTDOWN_MS) / 3);
    const stopping = closing.quietly(() => listeners.stop(), {
      area: 'broker',
      phase: 'listeners',
    });
    if (await timeLimits.outlasts(stopping, phaseMs)) {
      log.warn('broker listeners did not stop in time', { timeoutMs: phaseMs });
    }
    await Promise.all(
      // A close builds nothing: a setup left without .attach() was never started.
      brokers.$leyyo.attached().map(async (connection) => {
        const fields = { area: 'broker', connection: connection.name };
        const disconnecting = closing.quietly(() => connection.close(phaseMs), fields);
        if (await timeLimits.outlasts(disconnecting, phaseMs)) {
          log.warn('a broker connection did not close in time', { ...fields, timeoutMs: phaseMs });
        }
      }),
    );
  }

  /** How `connections` opens a broker, and when (its direction, whether it is eager). */
  private _specOf(broker: BrokerBase): ConnectionSpec {
    return {
      area: 'broker',
      name: broker.name,
      open: (signal?: AbortSignal) => broker.connect(signal),
      probe: () => connections.probe(broker),
      restore: () => this._restore(broker.name),
      unavailable: () =>
        new BrokerUnavailableError({ connection: broker.name, driver: broker.tech, op: 'down' }),
      direction: broker.direction,
      isEager: broker.$leyyo.isEager(),
    };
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
          // A broker left for its first publish is UP, with the listeners held back on it.
          idleDetails: () => this._heldOf(connection.name),
          check: async (signal) => {
            await connection.ping();
            return this._consumersOf(connection, signal);
          },
        });
      }
    }
  }

  /**
   * The consumers of a broker for its check: `DOWN` when one is down or a listener still waits
   * for the broker (`waiting`), with every consumer, the listeners held back (waiting for
   * `listeners.start`, never down) and the waiting ones in the details; nothing (`UP`) when the
   * pod has none of them.
   */
  private async _consumersOf(
    broker: BrokerBase,
    signal: AbortSignal,
  ): Promise<{ status: 'UP' | 'DOWN'; details: Record<string, unknown> } | undefined> {
    const consumers = await broker.consumers(signal);
    const held = this._heldOf(broker.name);
    const waiting = listeners.waiting(broker.name);
    if (consumers.length === 0 && held === undefined && waiting.length === 0) {
      return undefined;
    }
    return {
      // A listener still waiting while the broker answers takes nothing: the check is DOWN.
      status: consumers.some((c) => c.status === 'down') || waiting.length > 0 ? 'DOWN' : 'UP',
      details: {
        ...(consumers.length === 0 ? {} : { consumers }),
        ...held,
        ...(waiting.length === 0 ? {} : { waiting }),
      },
    };
  }

  /** The listeners held back on a broker, for its check; `undefined` without any. */
  private _heldOf(broker: string): { held: readonly string[] } | undefined {
    const held = listeners.held(broker);
    return held.length === 0 ? undefined : { held };
  }

  /**
   * Subscribes the listeners that waited for a broker that was down (not in a task of `leyyo
   * run`): the restore of its connection, run by the core each time it is back and again with
   * backoff while one of them fails.
   */
  private async _restore(broker: string): Promise<void> {
    if (!tasks.isTask) {
      await listeners.mountWaiting(broker);
    }
  }

  /** The state of a broker for its health check, once it was opened. */
  private _connectionOf(name: string): { connection?: Connection } {
    const connection = connections.find('broker', name);
    return connection === undefined ? {} : { connection };
  }
}
