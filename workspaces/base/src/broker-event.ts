import { AsyncLocalStorage } from 'node:async_hooks';
import { DeveloperError } from '@leyyo/core';

/** What the running delivery can do with its event; without `finish` its message has none. */
interface EventDelivery {
  readonly finish?: (tx: object | undefined) => Promise<void>;
}

/** The event of the message the running handler got. */
export interface BrokerEvent {
  /**
   * Keeps "this event is done" in the transaction of the handler: the effect of the message and
   * this are committed together or not at all, so the effect happens once however often the message
   * comes (broker-t632). Call it inside the transaction, before its end; without `tx` it joins the
   * open transaction of the call (`@Transactional`, `transaction(...)` of `@leyyo/sql`), with `tx`
   * the one `RecordStore.transaction(...)` handed out. The ledger of the broker must keep the events in the
   * same database (`BrokerInboxRecords` of `@leyyo/broker-records`). Other effects of the handler (a mail,
   * a call to another service) are not covered.
   *
   * `false` when the message has no event to keep (no `event-id` header, or `eventWindowMs: 0`): a
   * copy of it is not told apart.
   * @throws {BrokerEventHeldError} When the event is finished already, or this delivery outran its
   * claim and another one may have it: let it go through, so the transaction is rolled back.
   * @throws {DeveloperError} `leyyo.broker.event.no-delivery` outside the handler of a message;
   * `leyyo.broker.event.ledger-not-transactional` when the ledger cannot join a transaction.
   */
  finishInTransaction(tx?: object): Promise<boolean>;
}

/** The event of the running delivery, set by the broker around the handler. */
class BrokerEventScope {
  private readonly _deliveries = new AsyncLocalStorage<EventDelivery>();

  get current(): EventDelivery | undefined {
    return this._deliveries.getStore();
  }

  /** Runs a delivery with its event; one without hides that of a delivery around it. */
  within<T>(delivery: EventDelivery, work: () => Promise<T>): Promise<T> {
    return this._deliveries.run(delivery, work);
  }
}

/**
 * The event of the running delivery, for the broker.
 * @internal
 */
export const brokerEventScope = new BrokerEventScope();

class BrokerEventImpl implements BrokerEvent {
  async finishInTransaction(tx?: object): Promise<boolean> {
    const delivery = brokerEventScope.current;
    if (delivery === undefined) {
      throw new DeveloperError(
        'leyyo.broker.event.no-delivery',
        'No message is handled here, so there is no event to finish',
        {
          hint: 'The event is that of the message the running handler got; code outside a handler has none.',
          fix: 'Call brokerEvent.finishInTransaction() in the handler of the message (or in what it awaits), inside its transaction.',
        },
      );
    }
    if (delivery.finish === undefined) {
      return false;
    }
    await delivery.finish(tx);
    return true;
  }
}

/** The event of the message the running handler got. */
export const brokerEvent: BrokerEvent = new BrokerEventImpl();
