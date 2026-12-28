import { Config, Field } from '@leyyo/core';
import type { CloudEventsMode } from '../cloud-events-mode.ts';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `BrokerConfig`. */
export const BROKER_CONFIG = FQN.of('BrokerConfig');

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
  /**
   * `BROKER_EVENT_LEDGER`: the cache connection of `@leyyo/cache` that keeps the events the
   * listeners settled, for every broker without its own (`BROKER_{DRIVER}_EVENT_LEDGER`, which
   * wins); without both they are kept in the memory of the process.
   */
  @Field('leyyo.core.PlainText | undefined')
  eventLedger: string | undefined;
  /**
   * `BROKER_CLOUD_EVENTS`: how every broker writes its messages as CloudEvents (`off`, `binary`,
   * `structured`); wins over a broker's own `cloudEvents`. A listener reads every mode.
   */
  @Field('leyyo.broker.CloudEventsMode | undefined')
  cloudEvents: CloudEventsMode | undefined;
}
