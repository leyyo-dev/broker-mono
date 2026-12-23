// leyyo-define:literal
const ITEMS = [
  'backward',
  'backward-transitive',
  'forward',
  'forward-transitive',
  'full',
  'full-transitive',
  'none',
] as const;
/**
 * What a new schema of a subject must keep working, the compatibility modes of the Confluent
 * Schema Registry API in kebab-case: consumers of the new schema read what the last one wrote
 * (`backward`) or what every earlier one wrote (`backward-transitive`), consumers of the last
 * schema read what the new one writes (`forward`, `forward-transitive`), both (`full`,
 * `full-transitive`), or nothing is asked (`none`).
 */
export type SchemaCompatibility = (typeof ITEMS)[number];
/** Every value of `SchemaCompatibility`. */
export const SchemaCompatibilityItems: readonly [SchemaCompatibility, ...SchemaCompatibility[]] =
  ITEMS;
