// leyyo-define:literal
const ITEMS = ['pull', 'push'] as const;
/**
 * How the messages of a listener reach it: the driver takes them from the broker (`pull`, a
 * consumer of the driver), or the platform hands them to the application, which passes them to
 * `listeners.deliver(...)` (`push`: a queue consumer of an edge runtime, a function triggered by
 * a topic, a push subscription of a hosted broker).
 */
export type DeliveryMode = (typeof ITEMS)[number];
/** Every value of `DeliveryMode`. */
export const DeliveryModeItems: readonly [DeliveryMode, ...DeliveryMode[]] = ITEMS;
