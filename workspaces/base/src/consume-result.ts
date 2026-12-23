// leyyo-define:literal
const ITEMS = ['ok', 'retried', 'dead-letter', 'expired', 'kept'] as const;
/**
 * How a consumed message ended: at the first try, after retries, in the dead letters, `expired`
 * (past the deadline its publisher gave it: acknowledged without a try, never a dead letter), or
 * `kept`: a dead letter whose handler failed, given back to the broker so it stays.
 */
export type ConsumeResult = (typeof ITEMS)[number];
/** Every value of `ConsumeResult`. */
export const ConsumeResultItems: readonly [ConsumeResult, ...ConsumeResult[]] = ITEMS;
