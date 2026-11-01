import { Config, Field } from '@leyyo/core';

/**
 * Settings of the Kafka connection (`KAFKA_*`). The brokers may also be given in code through
 * `.kafka({ brokers })`; a second connection reads its own section (`forkConfig`).
 */
@Config('leyyo.broker.kafka.KafkaConfig', { prefix: 'KAFKA' })
export class KafkaConfig {
  /** `host:port` of the brokers, separated by `;` (`KAFKA_BROKERS`). */
  @Field('List<text> | undefined') brokers: string[] | undefined;
}
