import { defineAslRules, type AslRuleSet } from '@leyyo/core';

/**
 * What only Kafka knows about a received message; the rest is in `messaging` of `@leyyo/core`
 * (system, destination, group, attempt).
 */
export interface KafkaCallFields {
  /** The partition of the topic the message came from. */
  readonly partition: number;
  /** The offset of the message in its partition; a 64-bit number, kept as text. */
  readonly offset: string;
}

/** The Kafka message of the running `event` context: `kafkaCall.partition`, `kafkaCall.offset`. */
export const kafkaCall: AslRuleSet<KafkaCallFields> = defineAslRules<KafkaCallFields>(
  'leyyo.broker.KafkaCall',
  {
    partition: {
      type: 'leyyo.core.Integer',
      kinds: ['event'],
      attribute: 'messaging.destination.partition.id',
    },
    offset: { type: 'leyyo.core.PlainText', kinds: ['event'], attribute: 'messaging.kafka.offset' },
  },
);
