import type * as RabbitmqClient from 'rabbitmq-client';

/**
 * The module of `rabbitmq-client`, loaded on its first use (when the broker opens): an
 * application whose broker never opens never loads it.
 */
interface RabbitmqLibrary {
  /** `rabbitmq-client`. */
  load(): Promise<typeof RabbitmqClient>;
}

class RabbitmqLibraryImpl implements RabbitmqLibrary {
  private _module: Promise<typeof RabbitmqClient> | undefined;

  load(): Promise<typeof RabbitmqClient> {
    this._module ??= import('rabbitmq-client');
    return this._module;
  }
}

/** The module of `rabbitmq-client`, loaded on its first use. */
export const rabbitmqLibrary: RabbitmqLibrary = new RabbitmqLibraryImpl();
