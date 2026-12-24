// leyyo-define:literal
const ITEMS = ['json', 'avro', 'protobuf'] as const;
/**
 * How the payload of an event is written and which schema of it the registry keeps: JSON text with
 * a JSON Schema (`json`), or bytes in the wire format of the registry with an Avro (`avro`) or a
 * Protobuf (`protobuf`) schema.
 */
export type SchemaFormat = (typeof ITEMS)[number];
/** Every value of `SchemaFormat`. */
export const SchemaFormatItems: readonly [SchemaFormat, ...SchemaFormat[]] = ITEMS;
