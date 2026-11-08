import { HookSet, type SourceHook } from '@leyyo/core';

/**
 * The hook of the broker area (leyyo/common-mono's `docs/hooks.md`): told when a broker opens and
 * when it closes. Attached with `brokers.hook(...)`.
 */
export type BrokerHook = SourceHook;

/** The hooks of the broker area; `brokers.hook(...)` adds to it, `BrokerBase` sends through it. */
export const brokerHooks = new HookSet<BrokerHook>('broker', '@leyyo/broker');
