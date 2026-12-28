import { backgroundWork, DeveloperError, lifecycle, logger } from '@leyyo/core';
import {
  BROKER_KEY_HEADER,
  BrokerUnavailableError,
  listeners,
  type RetryMode,
  wireValueTool,
  type WireMessage,
} from '@leyyo/broker';
import { FQN } from './leyyo/namespace.ts';

const log = logger.named(FQN.of('FunctionsPubsub'));

/** The message of a Pub/Sub push, as far as Leyyo reads it. */
export interface PubsubPushMessage {
  /** The data, in base64. */
  readonly data?: string;
  readonly attributes?: Readonly<Record<string, string>>;
  readonly messageId?: string;
}

/**
 * The body of a Pub/Sub push: the `data` of a CloudEvent of the type
 * `google.cloud.pubsub.topic.v1.messagePublished`, or the body a push subscription posts.
 */
export interface PubsubPushBody {
  readonly message: PubsubPushMessage;
  /** `projects/<project>/subscriptions/<name>`. */
  readonly subscription?: string;
  /** Counted by Pub/Sub from 1, only for a subscription with a dead-letter policy. */
  readonly deliveryAttempt?: number;
}

/** A CloudEvent of a Pub/Sub message (Eventarc, a Cloud Run function's `cloudEvent`). */
export interface PubsubCloudEvent {
  readonly type?: string;
  /** `//pubsub.googleapis.com/projects/<project>/topics/<topic>`. */
  readonly source?: string;
  readonly data?: PubsubPushBody;
}

/** Options of `functionsPubsub.handler(...)` and `functionsPubsub.handle(...)`. */
export interface PubsubHandlerOptions {
  /**
   * The topic of the messages; read from the `source` of a CloudEvent when left out, so it is
   * needed only for the body of a push subscription.
   */
  readonly topic?: string;
  /** The broker of the listeners; `main` when left out. */
  readonly broker?: string;
  /** The consumer group, when several pushed listeners read the topic. */
  readonly group?: string;
  /** Who tries a failed message again: Pub/Sub (`single-try`, the default) or the process. */
  readonly retryMode?: RetryMode;
  /**
   * How long the call waits, before it returns, for the work the listener deferred (`asl.defer`):
   * Cloud Run may take the CPU away after the answer. 2 seconds when left out; `0` waits for
   * nothing.
   */
  readonly settleMs?: number;
}

/** The default of `settleMs`. */
const SETTLE_MS = 2_000;
/** The type of the CloudEvent of a Pub/Sub message. */
const MESSAGE_PUBLISHED = 'google.cloud.pubsub.topic.v1.messagePublished';

/**
 * Pub/Sub push on Cloud Run functions (server-464): a message Pub/Sub pushes, as a CloudEvent or
 * as the body of a push subscription, goes to the pushed listeners (`listeners.useMode('push')`)
 * through `listeners.deliver`. Pub/Sub acknowledges a push that is answered and pushes again one
 * that fails, so a message given back makes the call throw.
 */
class FunctionsPubsub {
  /**
   * The handler of a CloudEvent function (`cloudEvent(name, handler)` of
   * `@google-cloud/functions-framework`): starts the application on the first call
   * (`lifecycle.startOnce()`), then delivers the message.
   */
  handler(options: PubsubHandlerOptions = {}): (event: PubsubCloudEvent) => Promise<void> {
    return async (event) => {
      await lifecycle.startOnce();
      await this.handle(event, options);
    };
  }

  /**
   * Delivers one pushed message: a CloudEvent, or the body of a push subscription (for a route of
   * its own); the application has started.
   * @throws {DeveloperError} `leyyo.broker.gcp.not-pubsub-push` for anything else, and for a body
   * whose topic is neither given nor in a CloudEvent's `source`.
   * @throws {BrokerUnavailableError} 503, or the error of the try, for a message given back:
   * Pub/Sub pushes it again.
   */
  async handle(event: unknown, options: PubsubHandlerOptions = {}): Promise<void> {
    const { body, topic } = this._read(event, options);
    const [outcome] = await listeners.deliver({
      ...(options.broker === undefined ? {} : { broker: options.broker }),
      ...(options.group === undefined ? {} : { group: options.group }),
      ...(options.retryMode === undefined ? {} : { retryMode: options.retryMode }),
      topic,
      messages: [this._wireOf(body)],
    });
    if (!(await backgroundWork.settleWithin(options.settleMs ?? SETTLE_MS))) {
      log.warn('deferred work is still running when the function returns; it is left', {
        pending: backgroundWork.pending,
      });
    }
    if (outcome?.isAcked !== true) {
      throw BrokerUnavailableError.cast(outcome?.error, { op: 'deliver', topic });
    }
  }

  /** The push body and the topic of an event. */
  private _read(
    event: unknown,
    options: PubsubHandlerOptions,
  ): { body: PubsubPushBody; topic: string } {
    const isObject = (value: unknown): value is Record<string, unknown> =>
      typeof value === 'object' && value !== null;
    const isBody = (value: unknown): value is PubsubPushBody =>
      isObject(value) && isObject(value['message']);
    if (isObject(event) && event['type'] === MESSAGE_PUBLISHED && isBody(event['data'])) {
      const source = typeof event['source'] === 'string' ? event['source'] : '';
      const topic = options.topic ?? /\/topics\/([^/]+)$/.exec(source)?.[1];
      if (topic !== undefined) {
        return { body: event['data'], topic };
      }
    } else if (isBody(event) && options.topic !== undefined) {
      return { body: event, topic: options.topic };
    }
    throw new DeveloperError('leyyo.broker.gcp.not-pubsub-push', 'The event is no Pub/Sub push', {
      hint: 'A CloudEvent of google.cloud.pubsub.topic.v1.messagePublished names its topic in its source; the body of a push subscription does not.',
      fix: 'Give the function a Pub/Sub trigger, or pass { topic } for the body of a push subscription.',
    });
  }

  /** A message as the base takes it, from the pushed one. */
  private _wireOf(body: PubsubPushBody): WireMessage {
    const { [BROKER_KEY_HEADER]: key, ...headers } = body.message.attributes ?? {};
    const attempt = body.deliveryAttempt;
    return {
      ...(key === undefined ? {} : { key }),
      value: wireValueTool.read(Buffer.from(body.message.data ?? '', 'base64')),
      headers,
      ...(body.message.messageId === undefined ? {} : { messageId: body.message.messageId }),
      ...(typeof attempt === 'number' && Number.isSafeInteger(attempt) && attempt > 0
        ? { deliveryCount: attempt }
        : {}),
    };
  }
}

/** Pub/Sub push on Cloud Run functions: a pushed message to the pushed listeners. */
export const functionsPubsub = new FunctionsPubsub();
