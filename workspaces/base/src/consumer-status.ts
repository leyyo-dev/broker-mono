// leyyo-define:literal
const ITEMS = ['running', 'starting', 'paused', 'down'] as const;
/**
 * How a consumer of the pod is doing: it takes messages (`running`), its first start is under way
 * (`starting`), a pause of the hub holds it (`paused`), or it should take messages and does not
 * (`down`: its loop ended by itself, or a resume failed and is tried again in the background).
 */
export type ConsumerStatus = (typeof ITEMS)[number];
/** Every value of `ConsumerStatus`. */
export const ConsumerStatusItems: readonly [ConsumerStatus, ...ConsumerStatus[]] = ITEMS;
