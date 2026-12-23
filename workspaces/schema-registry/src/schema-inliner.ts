/** A JSON Schema object. */
type Schema = Readonly<Record<string, unknown>>;

/** A schema without names of classes: its root and the definitions that had to stay. */
export interface InlinedSchema {
  readonly root: Schema;
  /** The definitions of the classes that hold themselves, under `def1`, `def2`, ...; else empty. */
  readonly defs: Readonly<Record<string, Schema>>;
}

/**
 * Writes the definitions of a JSON Schema where they are referred to, so the names of the classes
 * they come from are not in the schema: a renamed class gives the same text. A class that holds
 * itself (directly or through others) cannot be written out without end; it stays a definition,
 * named by the order in which it is met (`def1`, `def2`, ...), never by its class.
 */
export class SchemaInliner {
  /** The kept definitions: the name of the class to its name in the schema. */
  private readonly _kept = new Map<string, string>();

  /** Takes the definitions by name and the prefix of the references to them (`#/$defs/`). */
  constructor(
    private readonly _defs: Readonly<Record<string, unknown>>,
    private readonly _prefix: string,
  ) {}

  /** The schema with every reference written out. */
  inline(schema: Schema): InlinedSchema {
    const root = this._walk(schema, []) as Schema;
    const defs: Record<string, Schema> = {};
    // A kept definition may keep others: the map grows while it is read.
    for (const [name, kept] of this._kept) {
      defs[kept] = this._walk(this._defs[name], [name]) as Schema;
    }
    return { root, defs };
  }

  /** A copy of `node` with its references written out; `open` are the classes being written. */
  private _walk(node: unknown, open: readonly string[]): unknown {
    if (Array.isArray(node)) {
      return node.map((n: unknown) => this._walk(n, open));
    }
    if (typeof node !== 'object' || node === null) {
      return node;
    }
    const fields = node as Schema;
    const ref = fields['$ref'];
    const name =
      typeof ref === 'string' && ref.startsWith(this._prefix)
        ? ref.slice(this._prefix.length)
        : undefined;
    const rest = Object.fromEntries(
      Object.entries(fields)
        .filter(([key]) => name === undefined || key !== '$ref')
        .map(([key, value]) => [key, this._walk(value, open)]),
    );
    if (name === undefined || this._defs[name] === undefined) {
      return name === undefined ? rest : { $ref: ref, ...rest };
    }
    if (open.includes(name)) {
      // It holds itself: referred to by a name of the schema's own.
      let kept = this._kept.get(name);
      if (kept === undefined) {
        kept = `def${String(this._kept.size + 1)}`;
        this._kept.set(name, kept);
      }
      return { $ref: `${this._prefix}${kept}`, ...rest };
    }
    const written = this._walk(this._defs[name], [...open, name]) as Schema;
    // Keywords next to a reference apply together with what it refers to.
    return Object.keys(rest).length === 0 ? written : { allOf: [written], ...rest };
  }
}
