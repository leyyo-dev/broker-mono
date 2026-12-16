import { DeveloperError } from '@leyyo/core';
import { BrokerBase, type Subscription, type WireConsumer } from './base.ts';

/**
 * The broker `brokers.get(name)` answers in an isolated worker (common-1683): it stands for the
 * main thread's broker of the name and opens no connection. `publish`, `publishMany`,
 * `ensureTopics` and `replay` go to the main thread through the relay of the broker
 * (`leyyo.broker.publish`, `leyyo.broker.ensure-topics`, `leyyo.broker.replay`); anything that
 * would open a connection in the worker (`connect`, `subscribe`, `native`) is a developer error.
 * @internal
 */
export class BrokerRelayed extends BrokerBase<never> {
  /** A worker opens no broker. */
  private readonly _isOpen: boolean = false;

  /** Stands for the main thread's broker `name`. */
  constructor(name: string) {
    super('relayed', name, { options: {} });
  }

  /**
   * A worker has no client of the library.
   * @throws {DeveloperError} `leyyo.broker.worker-call`.
   */
  get native(): never {
    throw this._refused('native');
  }

  /** Never open: the main thread's broker is. */
  get isConnected(): boolean {
    // The base declares an accessor; the state is the one that never changes here.
    return this._isOpen;
  }

  /**
   * A worker opens no broker.
   * @throws {DeveloperError} `leyyo.broker.worker-call`.
   */
  override connect(): Promise<void> {
    return Promise.reject(this._refused('connect'));
  }

  /**
   * A worker consumes nothing: its listeners are the main thread's.
   * @throws {DeveloperError} `leyyo.broker.worker-call`.
   */
  override subscribe(): Promise<Subscription> {
    return Promise.reject(this._refused('subscribe'));
  }

  protected open(): Promise<void> {
    return Promise.reject(this._refused('connect'));
  }

  protected send(): Promise<void> {
    return Promise.reject(this._refused('send'));
  }

  protected createTopics(): Promise<void> {
    return Promise.reject(this._refused('ensureTopics'));
  }

  protected consume(): Promise<WireConsumer> {
    return Promise.reject(this._refused('subscribe'));
  }

  protected disconnect(): Promise<void> {
    // Nothing was opened.
    return Promise.resolve();
  }

  /** The error of a call a broker of an isolated worker does not make. */
  private _refused(call: string): DeveloperError {
    return new DeveloperError(
      'leyyo.broker.worker-call',
      `A broker in an isolated worker does not ${call}`,
      {
        connection: this.name,
        driver: this.tech,
        call,
        hint: 'An isolated worker opens no broker connection: brokers.get(name) there stands for the main thread broker of the name, and only publish, publishMany, ensureTopics and replay go to it.',
        fix: `Call ${call} on the main thread (a listener there, or the code that starts the isolated call), or use publish, publishMany, ensureTopics or replay of brokers.get('${this.name}') in the worker.`,
      },
    );
  }
}
