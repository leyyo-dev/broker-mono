import { Config, Field } from '@leyyo/core';

/** The FQN of `BrokerConfig`. */
export const BROKER_CONFIG = 'leyyo.broker.BrokerConfig';

/**
 * The settings of every broker of the process, `BROKER_*`: operations force an open or hold the
 * listeners back without code. Each wins over the same key of a broker's own config
 * (`BROKER_KAFKA_EAGER`, `BROKER_KAFKA_LISTENERS`) and over its `.configure(...)`.
 */
@Config(BROKER_CONFIG, { prefix: 'BROKER' })
export class BrokerConfig {
  /**
   * `BROKER_EAGER`: every broker opens at start, also one without listeners; when unset each
   * broker's own `eager` decides (off by default: a broker without listeners opens on its first
   * publish).
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `BROKER_LISTENERS`: `off` holds the listeners of every broker back at start (web pods of an
   * image whose worker pods consume); `listeners.start(...)` starts them. When unset each broker's
   * own `listeners` decides (on by default).
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
}
