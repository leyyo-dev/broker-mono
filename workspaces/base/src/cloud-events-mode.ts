// leyyo-define:literal
const ITEMS = ['off', 'binary', 'structured'] as const;
/**
 * How a broker writes its messages as CloudEvents 1.0 (CNCF): not at all (`off`, Leyyo's own
 * headers only), the attributes as headers next to the JSON data (`binary`), or the whole event as
 * one JSON body of `application/cloudevents+json` (`structured`). A listener reads every mode.
 */
export type CloudEventsMode = (typeof ITEMS)[number];
/** Every value of `CloudEventsMode`. */
export const CloudEventsModeItems: readonly [CloudEventsMode, ...CloudEventsMode[]] = ITEMS;
