import { Config, Field } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';

/**
 * The exception that lets `BrokerMemory` run outside `development` and `test` (`BROKER_MEMORY_*`).
 */
@Config(FQN, { prefix: 'BROKER_MEMORY', onDemand: true })
export class BrokerMemoryConfig {
  /**
   * `BROKER_MEMORY_REASON`: why a broker in the process's memory is fine in this environment (one
   * process, a demo, a preview deploy). Its messages reach only the listeners of the same process
   * and are lost with it; without a reason it does not open outside `development` and `test`.
   */
  @Field('string | undefined')
  reason?: string;
}
