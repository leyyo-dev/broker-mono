import type * as NatsJetstream from '@nats-io/jetstream';
import type * as NatsTransport from '@nats-io/transport-node';

/**
 * The modules of the NATS library, loaded on their first use (when the broker opens): an
 * application whose broker never opens never loads them.
 */
interface NatsLibrary {
  /** `@nats-io/transport-node`. */
  transport(): Promise<typeof NatsTransport>;
  /** `@nats-io/jetstream`. */
  jetstream(): Promise<typeof NatsJetstream>;
}

class NatsLibraryImpl implements NatsLibrary {
  private _transport: Promise<typeof NatsTransport> | undefined;
  private _jetstream: Promise<typeof NatsJetstream> | undefined;

  transport(): Promise<typeof NatsTransport> {
    this._transport ??= import('@nats-io/transport-node');
    return this._transport;
  }

  jetstream(): Promise<typeof NatsJetstream> {
    this._jetstream ??= import('@nats-io/jetstream');
    return this._jetstream;
  }
}

/** The modules of the NATS library, loaded on their first use. */
export const natsLibrary: NatsLibrary = new NatsLibraryImpl();
