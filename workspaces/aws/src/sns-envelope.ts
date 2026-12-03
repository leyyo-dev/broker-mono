import { BROKER_KEY_HEADER, type WireMessage } from '@leyyo/broker';
import type { Message } from '@aws-sdk/client-sqs';
import { BrokerEnvelopeInvalidError } from './errors/broker-envelope-invalid.error.ts';

/** SNS takes at most ten message attributes; the headers travel as one, in JSON. */
export const SNS_HEADERS_ATTRIBUTE = 'headers';

/** The body of an SQS message an SNS topic delivered (not raw). */
interface SnsEnvelope {
  readonly MessageId?: string;
  readonly TopicArn?: string;
  readonly Message?: string;
  readonly MessageAttributes?: Readonly<Record<string, { readonly Value?: string }>>;
}

/** A received message as the base takes it, or why it is not an SNS envelope. */
type Unwrapped =
  | { readonly topic: string; readonly wire: WireMessage }
  | { readonly topic: string; readonly error: BrokerEnvelopeInvalidError };

/**
 * Reads the SNS envelope of an SQS message, one the driver received or one a Lambda trigger
 * handed over (server-464).
 */
class SnsEnvelopeReader {
  /** The topic of an SNS name: without `.fifo`, `_` back to dots. */
  topicOf(name: string): string {
    return (name.endsWith('.fifo') ? name.slice(0, -'.fifo'.length) : name).replaceAll('_', '.');
  }

  /**
   * The topic and the message of an SNS envelope, or why the body is not one. The topic of a
   * body that names none is `fallback` (the group's first topic, when it is known).
   */
  unwrap(
    message: Pick<Message, 'Body' | 'Attributes'>,
    group: string | undefined,
    fallback: string,
  ): Unwrapped {
    const invalid = (reason: string, cause?: unknown): Unwrapped => {
      const params = { group, reason };
      return {
        topic: fallback,
        error:
          cause === undefined
            ? new BrokerEnvelopeInvalidError(params)
            : BrokerEnvelopeInvalidError.from(cause, params),
      };
    };
    let envelope: unknown;
    try {
      envelope = JSON.parse(message.Body ?? '');
    } catch (e) {
      return invalid('the body is not JSON', e);
    }
    const {
      TopicArn,
      Message: value,
      MessageId,
      MessageAttributes,
    } = (typeof envelope === 'object' && envelope !== null ? envelope : {}) as SnsEnvelope;
    if (typeof TopicArn !== 'string' || typeof value !== 'string') {
      return invalid('no TopicArn or Message');
    }
    const topic = this.topicOf(TopicArn.split(':').pop() ?? '');
    let all: unknown;
    try {
      all = JSON.parse(MessageAttributes?.[SNS_HEADERS_ATTRIBUTE]?.Value ?? '{}');
    } catch (e) {
      const failed = invalid('the headers attribute is not JSON', e);
      return { ...failed, topic };
    }
    if (typeof all !== 'object' || all === null || Array.isArray(all)) {
      return { ...invalid('the headers attribute is not an object'), topic };
    }
    const headers: Record<string, string> = {};
    let key: string | undefined;
    for (const [name, header] of Object.entries(all)) {
      if (typeof header !== 'string') {
        continue;
      }
      if (name === BROKER_KEY_HEADER) {
        key = header;
      } else {
        headers[name] = header;
      }
    }
    // Counted by SQS, the first receive included.
    const received = Number(message.Attributes?.ApproximateReceiveCount);
    return {
      topic,
      wire: {
        ...(key === undefined ? {} : { key }),
        value,
        headers,
        ...(typeof MessageId === 'string' ? { messageId: MessageId } : {}),
        ...(Number.isSafeInteger(received) && received > 0 ? { deliveryCount: received } : {}),
      },
    };
  }
}

/** Reads the SNS envelopes of SQS messages. */
export const snsEnvelope = new SnsEnvelopeReader();
