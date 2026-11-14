// samet-define:literal
const ITEMS = ['ok', 'retried', 'dead-letter', 'dropped'] as const;
/** How a consumed message ended: at the first try, after retries, in the dead letters, or dropped. */
export type ConsumeResult = (typeof ITEMS)[number];
/** Every value of `ConsumeResult`. */
export const ConsumeResultItems: readonly [ConsumeResult, ...ConsumeResult[]] = ITEMS;
