// leyyo-define:literal
const ITEMS = ['in-process', 'single-try'] as const;
/**
 * Who tries a pushed message again after a failed try: the process, waiting between the tries as
 * a pulled message does (`in-process`), or the platform that pushed it (`single-try`): one try per
 * delivery, a failed one is given back with the wait before the next try, and the platform's count
 * of deliveries (`WireMessage.deliveryCount`) decides when it goes to the dead letters.
 */
export type RetryMode = (typeof ITEMS)[number];
/** Every value of `RetryMode`. */
export const RetryModeItems: readonly [RetryMode, ...RetryMode[]] = ITEMS;
