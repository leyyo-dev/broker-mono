import type { HubTopics } from '@leyyo/core';
import { BrokerBase } from './base.ts';
import { brokers } from './pool.ts';

/**
 * The domain topics of the hub over a broker (leyyo/common-mono `docs/hooks.md`, section 6.6):
 * `hub.useTopics(brokerHubTopics('main'))`. The topics of each mode are one consumer of this pod:
 * `broadcast` a group of the pod, `<service>.hub-topics.<instance>`, so every pod hears every
 * message; `shared` the group of the service, `<service>.hub-topics`, so one pod takes each
 * message and a failure is tried again, then moved to the dead letters. The broker is given as
 * itself or by the name it was attached under, found on first use.
 */
export function brokerHubTopics(ref: BrokerBase | string = 'main'): HubTopics {
  let broker: BrokerBase | undefined;
  return {
    subscribe: async (topics, handler, options) => {
      broker ??= ref instanceof BrokerBase ? ref : brokers.get(ref);
      const subscription = await broker.subscribe<unknown>({
        topics,
        purpose: 'hub-topics',
        isBroadcast: options.mode !== 'shared',
        handler: (message) => handler(message.topic, message.key, message.data),
      });
      return () => subscription.stop();
    },
  };
}
