/** The dialect Glue takes: it knows JSON Schema up to draft-07. */
const DRAFT_7 = 'http://json-schema.org/draft-07/schema#';
/** The definitions of a schema, in 2020-12 and in draft-07. */
const DEFS = '#/$defs/';
const DEFINITIONS = '#/definitions/';
/** The keywords whose value is a schema for each name: the names are no keywords. */
const NAMED: ReadonlySet<string> = new Set(['properties', 'patternProperties', 'definitions']);

/** Writes a JSON Schema of 2020-12, as `@leyyo/doc` makes it, in draft-07. */
interface Draft7Schema {
  /** The text of the schema in draft-07. */
  write(schema: string): string;
}

class Draft7SchemaImpl implements Draft7Schema {
  write(schema: string): string {
    const root = this._walk(JSON.parse(schema)) as Readonly<Record<string, unknown>>;
    return JSON.stringify({ ...root, $schema: DRAFT_7 });
  }

  private _walk(node: unknown): unknown {
    if (Array.isArray(node)) {
      return node.map((n: unknown) => this._walk(n));
    }
    if (typeof node !== 'object' || node === null) {
      return node;
    }
    const given = node as Readonly<Record<string, unknown>>;
    const out: [string, unknown][] = [];
    for (const [key, value] of Object.entries(given)) {
      const name = key === '$defs' ? 'definitions' : key;
      if (key === 'const' || key === 'enum' || key === 'default' || key === 'examples') {
        // Values, not schemas.
        out.push([key, value]);
      } else if (key === '$ref' && typeof value === 'string' && value.startsWith(DEFS)) {
        out.push([key, DEFINITIONS + value.slice(DEFS.length)]);
      } else if (key === 'prefixItems') {
        // A tuple: its places were `items`, what follows them `additionalItems`.
        out.push(['items', this._walk(value)]);
      } else if (key === 'items' && given['prefixItems'] !== undefined) {
        out.push(['additionalItems', this._walk(value)]);
      } else if (NAMED.has(name) && typeof value === 'object' && value !== null) {
        out.push([
          name,
          Object.fromEntries(Object.entries(value).map(([k, v]) => [k, this._walk(v)])),
        ]);
      } else {
        out.push([name, this._walk(value)]);
      }
    }
    return Object.fromEntries(out);
  }
}

/** Writes a JSON Schema in draft-07. */
export const draft7Schema: Draft7Schema = new Draft7SchemaImpl();
