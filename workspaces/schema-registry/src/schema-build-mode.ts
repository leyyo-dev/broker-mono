// leyyo-define:literal
const ITEMS = ['schemas', 'check', 'register'] as const;
/**
 * What `schemaRegistryBuild` does: gives the schemas without asking the registry (`schemas`), asks
 * it whether they keep the compatibility (`check`), or registers them too (`register`).
 */
export type SchemaBuildMode = (typeof ITEMS)[number];
/** Every value of `SchemaBuildMode`. */
export const SchemaBuildModeItems: readonly [SchemaBuildMode, ...SchemaBuildMode[]] = ITEMS;
