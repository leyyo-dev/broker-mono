import { defineAslRules, type AslRuleSet } from '@leyyo/core';

/**
 * What only JetStream knows about a received message; the rest is in `messaging` of `@leyyo/core`
 * (system, destination, group, messageId, attempt).
 */
export interface NatsCallFields {
  /** The stream that keeps the message. */
  readonly stream: string;
  /** The sequence of the message in its stream. */
  readonly sequence: number;
}

/** The JetStream message of the running `event` context: `natsCall.stream`, `natsCall.sequence`. */
export const natsCall: AslRuleSet<NatsCallFields> = defineAslRules<NatsCallFields>(
  'leyyo.broker.NatsCall',
  {
    stream: { type: 'leyyo.core.PlainText', kinds: ['event'] },
    sequence: { type: 'leyyo.core.Integer', kinds: ['event'] },
  },
);
