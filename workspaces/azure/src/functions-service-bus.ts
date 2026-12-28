import { backgroundWork, lifecycle, logger } from '@leyyo/core';
import {
  BROKER_KEY_HEADER,
  BrokerUnavailableError,
  listeners,
  type RetryMode,
  wireValueTool,
  type WireMessage,
} from '@leyyo/broker';
import { FQN } from './leyyo/namespace.ts';

const log = logger.named(FQN.of('FunctionsServiceBus'));

/** The part of the invocation context of Azure Functions that the handler reads. */
export interface ServiceBusFunctionContext {
  /**
   * The metadata of the trigger: `messageId`, `deliveryCount` and `applicationProperties` for one
   * message, `messageIdArray`, `deliveryCountArray` and `applicationPropertiesArray` for a batch
   * (`cardinality: 'many'`).
   */
  readonly triggerMetadata?: Readonly<Record<string, unknown>>;
}

/** Options of `functionsServiceBus.handler(...)`. */
export interface ServiceBusHandlerOptions {
  /** The topic the function's trigger reads (the Service Bus topic of the same name). */
  readonly topic: string;
  /** The broker of the listeners; `main` when left out. */
  readonly broker?: string;
  /** The consumer group, when several pushed listeners read the topic. */
  readonly group?: string;
  /** Who tries a failed message again: Service Bus (`single-try`, the default) or the process. */
  readonly retryMode?: RetryMode;
  /**
   * How long the call waits, before it returns, for the work the listeners deferred
   * (`asl.defer`): the platform may freeze the instance after it. 2 seconds when left out; `0`
   * waits for nothing.
   */
  readonly settleMs?: number;
}

/** The default of `settleMs`. */
const SETTLE_MS = 2_000;

/**
 * The Service Bus trigger of Azure Functions (server-464): the messages of a group's subscription
 * go to the pushed listeners (`listeners.useMode('push')`) through `listeners.deliver`. The host
 * completes the messages when the handler returns and abandons them when it throws, so a message
 * given back makes the handler throw.
 */
class FunctionsServiceBus {
  /**
   * The handler of a Service Bus topic function (`app.serviceBusTopic(name, { ..., handler })`):
   * starts the application on the first call (`lifecycle.startOnce()`), then delivers the message,
   * or the messages of a batch in their order.
   * @throws {BrokerUnavailableError} 503, or the error of the try, for a message given back: the
   * host abandons the message (every message of a batch), and Service Bus delivers it again.
   */
  handler(
    options: ServiceBusHandlerOptions,
  ): (message: unknown, context?: ServiceBusFunctionContext) => Promise<void> {
    return async (message, context) => {
      await lifecycle.startOnce();
      await this.handle(message, context, options);
    };
  }

  /**
   * Delivers the message, or the messages of a batch in their order, stopping at the first one
   * given back; the application has started.
   * @throws {BrokerUnavailableError} 503, or the error of the try, for a message given back.
   */
  async handle(
    message: unknown,
    context: ServiceBusFunctionContext | undefined,
    options: ServiceBusHandlerOptions,
  ): Promise<void> {
    const metadata = context?.triggerMetadata ?? {};
    const isBatch = Array.isArray(metadata['messageIdArray']) && Array.isArray(message);
    const bodies: readonly unknown[] = isBatch ? (message as unknown[]) : [message];
    const wires = bodies.map((body, index) =>
      this._wireOf(
        body,
        isBatch ? this._at(metadata['messageIdArray'], index) : metadata['messageId'],
        isBatch ? this._at(metadata['deliveryCountArray'], index) : metadata['deliveryCount'],
        isBatch
          ? this._at(metadata['applicationPropertiesArray'], index)
          : metadata['applicationProperties'],
      ),
    );
    for (const wire of wires) {
      // One by one: the host settles the batch as a whole, so the rest is not tried after a
      // message given back; the messages before it come again too.
      const [outcome] = await listeners.deliver({
        ...(options.broker === undefined ? {} : { broker: options.broker }),
        ...(options.group === undefined ? {} : { group: options.group }),
        ...(options.retryMode === undefined ? {} : { retryMode: options.retryMode }),
        topic: options.topic,
        messages: [wire],
      });
      if (outcome?.isAcked !== true) {
        await this._settle(options);
        throw BrokerUnavailableError.cast(outcome?.error, {
          op: 'deliver',
          topic: options.topic,
        });
      }
    }
    await this._settle(options);
  }

  /** A message as the base takes it, from the body and the metadata of the host. */
  private _wireOf(
    body: unknown,
    messageId: unknown,
    deliveryCount: unknown,
    properties: unknown,
  ): WireMessage {
    const headers: Record<string, string> = {};
    let key: string | undefined;
    if (typeof properties === 'object' && properties !== null) {
      for (const [name, value] of Object.entries(properties)) {
        if (typeof value !== 'string') {
          continue;
        }
        if (name === BROKER_KEY_HEADER) {
          key = value;
        } else {
          headers[name] = value;
        }
      }
    }
    const count = Number(deliveryCount);
    return {
      ...(key === undefined ? {} : { key }),
      value: this._valueOf(body),
      headers,
      ...(typeof messageId === 'string' ? { messageId } : {}),
      // Counted by the host from 1, this delivery included.
      ...(Number.isSafeInteger(count) && count > 0 ? { deliveryCount: count } : {}),
    };
  }

  /**
   * The value of a body as the host hands it: bytes as they are (`dataType: 'binary'`; a binary
   * format such as Avro needs it, since the host would turn the bytes into a broken text), text
   * that is JSON as it is, and anything the host parsed as JSON written back.
   */
  private _valueOf(body: unknown): string | Uint8Array {
    if (body instanceof Uint8Array) {
      return wireValueTool.read(body);
    }
    if (typeof body === 'string') {
      try {
        JSON.parse(body);
        return body;
      } catch {
        return JSON.stringify(body);
      }
    }
    return body === undefined ? 'null' : JSON.stringify(body);
  }

  /** The item of an array of the metadata. */
  private _at(list: unknown, index: number): unknown {
    return Array.isArray(list) ? (list as unknown[])[index] : undefined;
  }

  /** Waits for the deferred work, at most `settleMs`. */
  private async _settle(options: ServiceBusHandlerOptions): Promise<void> {
    if (!(await backgroundWork.settleWithin(options.settleMs ?? SETTLE_MS))) {
      log.warn('deferred work is still running when the function returns; it is left', {
        pending: backgroundWork.pending,
      });
    }
  }
}

/** The Service Bus trigger of Azure Functions: a group's messages to pushed listeners. */
export const functionsServiceBus = new FunctionsServiceBus();
