import { Config, Field } from '@leyyo/core';

/**
 * Settings of the NATS connection (`NATS_*`). The servers may also be given in code through
 * `.nats({ servers })`; a second connection reads its own section (`forkConfig`).
 */
@Config('leyyo.broker.nats.NatsConfig', { prefix: 'NATS' })
export class NatsConfig {
  /** `host:port` of the servers, separated by `;` (`NATS_SERVERS`). */
  @Field('List<text> | undefined') servers: string[] | undefined;
}
