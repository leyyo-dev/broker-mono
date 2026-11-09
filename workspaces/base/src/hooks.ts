import { HookSet, type MessagingHook } from '@leyyo/core';

/**
 * The hook of the broker area (leyyo/common-mono's `docs/hooks.md`): told when a broker opens and
 * when it closes, and of its endpoints (sections 7): a consumer declared and observed, a producer
 * observed, an assignment of its partitions. Attached with `brokers.hook(...)`.
 */
export type BrokerHook = MessagingHook;

/** The hooks of the broker area; `brokers.hook(...)` adds to it, `BrokerBase` sends through it. */
export const brokerHooks = new HookSet<BrokerHook>('broker', '@leyyo/broker');
