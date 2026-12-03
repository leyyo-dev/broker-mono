import { backgroundWork, DeveloperError, lifecycle, logger } from '@leyyo/core';
import { listeners, type RetryMode, type WireMessage } from '@leyyo/broker';
import { snsEnvelope } from './sns-envelope.ts';

const log = logger.named('leyyo.broker.aws.LambdaSqs');

/** One SQS message of a Lambda event, as far as Leyyo reads it. */
export interface SqsLambdaRecord {
  readonly messageId: string;
  readonly body: string;
  /** The system attributes: `ApproximateReceiveCount`, `MessageGroupId`, ... */
  readonly attributes?: Readonly<Record<string, string | undefined>>;
  /** `aws:sqs`. */
  readonly eventSource?: string;
  /** The ARN of the queue; a FIFO queue's ends with `.fifo`. */
  readonly eventSourceARN?: string;
}

/** The event of an SQS trigger. */
export interface SqsLambdaEvent {
  readonly Records: readonly SqsLambdaRecord[];
}

/**
 * The answer of an SQS trigger with `ReportBatchItemFailures` on: the messages given back. The
 * others are deleted from the queue.
 */
export interface SqsBatchResponse {
  readonly batchItemFailures: readonly { readonly itemIdentifier: string }[];
}

/** Options of `lambdaSqs.trigger(...)` and `lambdaSqs.handler(...)`. */
export interface SqsTriggerOptions {
  /** The broker of the listeners; `main` when left out. */
  readonly broker?: string;
  /** The consumer group, when several pushed listeners read a topic. */
  readonly group?: string;
  /** Who tries a failed message again: SQS (`single-try`, the default) or the process. */
  readonly retryMode?: RetryMode;
  /**
   * How long the call waits, before Lambda gets its answer, for the work the listeners deferred
   * (`asl.defer`): Lambda freezes the environment once the handler returned. 2 seconds when left
   * out; `0` waits for nothing.
   */
  readonly settleMs?: number;
}

/**
 * A trigger of a Lambda function that is not HTTP: `@leyyo/server-aws` asks each trigger of its
 * handler (`AwsLambdaProvider.handler({ triggers })`) whether it takes an event.
 */
export interface AwsLambdaTrigger {
  /** Whether the event is this trigger's. */
  matches(event: unknown): boolean;
  /** Handles the event; the application has started. */
  handle(event: unknown): Promise<unknown>;
}

/** One record, read: its message and topic, or why it cannot be delivered. */
type ReadRecord =
  | { readonly id: string; readonly topic: string; readonly wire: WireMessage }
  | { readonly id: string; readonly error: unknown };

/** The default of `settleMs`. */
const SETTLE_MS = 2_000;

/**
 * The SQS trigger of a Lambda function (server-464): the messages SNS delivered to the queue of a
 * group go to the pushed listeners (`listeners.useMode('push')`) through `listeners.deliver`, and
 * the messages given back are answered as `batchItemFailures`.
 */
class LambdaSqs {
  /** The trigger, for a function that serves HTTP too (`AwsLambdaProvider.handler({ triggers })`). */
  trigger(options: SqsTriggerOptions = {}): AwsLambdaTrigger {
    return {
      matches: (event) => this.isEvent(event),
      handle: (event) => this._handle(event, options),
    };
  }

  /**
   * The handler of a function that only takes SQS events: starts the application on the first
   * call (`lifecycle.startOnce()`), then delivers the event.
   */
  handler(options: SqsTriggerOptions = {}): (event: SqsLambdaEvent) => Promise<SqsBatchResponse> {
    return async (event) => {
      await lifecycle.startOnce();
      return this._handle(event, options);
    };
  }

  /** Whether an event is one of SQS: records whose `eventSource` is `aws:sqs`. */
  isEvent(event: unknown): event is SqsLambdaEvent {
    if (typeof event !== 'object' || event === null) {
      return false;
    }
    const records = (event as { Records?: unknown }).Records;
    return (
      Array.isArray(records) &&
      records.length > 0 &&
      records.every(
        (r: unknown) =>
          typeof r === 'object' &&
          r !== null &&
          (r as { eventSource?: unknown }).eventSource === 'aws:sqs',
      )
    );
  }

  /**
   * Delivers the records in their order: on a standard queue a run of records of one topic in one
   * `deliver`, on a FIFO queue one by one, and after a record given back every later one is given
   * back too, so a message group keeps its order.
   * @throws {DeveloperError} `leyyo.broker.aws.not-sqs-event` for an event that is not of SQS.
   */
  private async _handle(event: unknown, options: SqsTriggerOptions): Promise<SqsBatchResponse> {
    if (!this.isEvent(event)) {
      throw new DeveloperError('leyyo.broker.aws.not-sqs-event', 'The event is not of SQS', {
        hint: 'The SQS trigger takes the events of an SQS event source mapping only.',
        fix: 'Give the function an SQS trigger, or route other events to their own handler.',
      });
    }
    const read = event.Records.map((r) => this._read(r, options));
    const isFifo = event.Records[0]?.eventSourceARN?.endsWith('.fifo') === true;
    const failures: string[] = [];
    let isBlocked = false;
    let index = 0;
    while (index < read.length) {
      const first = read[index];
      if (first === undefined) {
        break;
      }
      if (isBlocked || !('wire' in first)) {
        if (!isBlocked && 'error' in first) {
          log.warn('an SQS message is not an SNS envelope; SQS delivers it again', {
            messageId: first.id,
            error: first.error,
          });
        }
        failures.push(first.id);
        isBlocked ||= isFifo;
        index += 1;
        continue;
      }
      const run = [first];
      while (!isFifo) {
        const next = read[index + run.length];
        if (next === undefined || !('wire' in next) || next.topic !== first.topic) {
          break;
        }
        run.push(next);
      }
      const outcomes = await listeners.deliver({
        ...(options.broker === undefined ? {} : { broker: options.broker }),
        ...(options.group === undefined ? {} : { group: options.group }),
        ...(options.retryMode === undefined ? {} : { retryMode: options.retryMode }),
        topic: first.topic,
        messages: run.map((r) => r.wire),
      });
      run.forEach((r, i) => {
        if (outcomes[i]?.isAcked !== true) {
          failures.push(r.id);
          isBlocked ||= isFifo;
        }
      });
      index += run.length;
    }
    await this._settle(options.settleMs ?? SETTLE_MS);
    return { batchItemFailures: failures.map((itemIdentifier) => ({ itemIdentifier })) };
  }

  /** The message and topic of a record, from its SNS envelope. */
  private _read(record: SqsLambdaRecord, options: SqsTriggerOptions): ReadRecord {
    const count = record.attributes?.['ApproximateReceiveCount'];
    const unwrapped = snsEnvelope.unwrap(
      {
        Body: record.body,
        ...(count === undefined ? {} : { Attributes: { ApproximateReceiveCount: count } }),
      },
      options.group,
      '',
    );
    return 'wire' in unwrapped
      ? {
          id: record.messageId,
          topic: unwrapped.topic,
          wire: { ...unwrapped.wire, messageId: record.messageId },
        }
      : { id: record.messageId, error: unwrapped.error };
  }

  /** Waits for the deferred work, at most `limitMs`. */
  private async _settle(limitMs: number): Promise<void> {
    if (limitMs <= 0 || backgroundWork.pending === 0) {
      return;
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    const isSettled = await Promise.race([
      backgroundWork.settle().then(() => true),
      new Promise<boolean>((resolve) => {
        timer = setTimeout(() => {
          resolve(false);
        }, limitMs);
      }),
    ]);
    clearTimeout(timer);
    if (!isSettled) {
      log.warn('deferred work is still running when the function answers; it is left', {
        pending: backgroundWork.pending,
      });
    }
  }
}

/** The SQS trigger of a Lambda function: SNS messages of a group's queue to pushed listeners. */
export const lambdaSqs = new LambdaSqs();
