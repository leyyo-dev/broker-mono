import type { DeveloperError } from '@leyyo/core';
import type { InlinedSchema } from './schema-inliner.ts';
import type { PayloadShape, RecordShape, ShapeField, ShapeSlot } from './payload-shape.ts';
import { topicName } from './topic-name.ts';
import { unmappedField, type MappedEvent } from './unmapped-field.ts';

/** A JSON Schema object. */
type Schema = Readonly<Record<string, unknown>>;

/** A name both Avro and Protobuf take. */
const NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;
/** The references to the definitions of classes that hold themselves. */
const REF = '#/$defs/';

/**
 * Reads the shape of a payload from its JSON Schema, the same one the registry gets for JSON, so
 * every format comes from one source. What a JSON Schema only checks (lengths, patterns, formats,
 * the values of an enum) is not in the shape: Avro and Protobuf cannot say it, and it changes no
 * value. What decides how a value is written must be known; a field that leaves it open is refused.
 */
export class PayloadShaper {
  /** The records of the kept definitions, by their name in the schema. */
  private readonly _kept = new Map<string, RecordShape>();
  /** The names given to the records. */
  private readonly _names = new Set<string>();

  /** Takes the event, for its errors and the name of its record, and its written-out schema. */
  constructor(
    private readonly _event: MappedEvent,
    private readonly _schema: InlinedSchema,
  ) {}

  /**
   * The shape of the payload.
   * @throws {DeveloperError} `leyyo.broker.schema.unmapped-field`.
   */
  read(): RecordShape {
    const slot = this._slot(this._schema.root, '', topicName.recordOf(this._event.topic));
    if (slot.shape.kind !== 'record' || slot.isNullable) {
      throw this._refuse('', 'it is no DTO', 'Give the event a DTO class with its fields.');
    }
    return slot.shape;
  }

  /** The shape of a place; `name` is what a record there is called. */
  private _slot(schema: unknown, path: string, name: string): ShapeSlot {
    const node = this._object(schema);
    const of = (shape: PayloadShape, isNullable = false): ShapeSlot => ({
      shape,
      isNullable,
      path,
    });
    if (typeof node['$ref'] === 'string' && node['$ref'].startsWith(REF)) {
      return of(this._keptOf(node['$ref'].slice(REF.length), path));
    }
    const all = node['allOf'];
    if (Array.isArray(all) && all.length === 1 && node['properties'] === undefined) {
      // How the inliner writes a class with a description of its own next to it.
      return this._slot(all[0], path, name);
    }
    const union = node['anyOf'] ?? node['oneOf'];
    if (Array.isArray(union)) {
      return this._union(union, path, name);
    }
    if (all !== undefined || node['not'] !== undefined || node['if'] !== undefined) {
      throw this._refuse(
        path,
        'its schema combines others',
        'Give the field one type with its own fields.',
      );
    }
    const values = Array.isArray(node['enum'])
      ? (node['enum'] as unknown[])
      : 'const' in node
        ? [node['const']]
        : undefined;
    if (values !== undefined) {
      return this._values(values, path);
    }
    const types = Array.isArray(node['type']) ? (node['type'] as unknown[]) : [node['type']];
    const [type, ...others] = types.filter((t) => t !== 'null');
    if (others.length > 0) {
      throw this._ambiguous(path);
    }
    return of(this._typed(type, node, path, name), types.includes('null'));
  }

  /** The shape of a schema with one `type`. */
  private _typed(type: unknown, node: Schema, path: string, name: string): PayloadShape {
    switch (type) {
      case 'string':
        return { kind: 'text' };
      case 'integer':
      case 'number':
      case 'boolean':
        return { kind: type };
      case 'array':
        if (node['prefixItems'] !== undefined || node['items'] === undefined) {
          throw this._refuse(
            path,
            'its items have no single type',
            'Give the list one item type, or make the tuple a class with a field per place.',
          );
        }
        return { kind: 'list', items: this._slot(node['items'], `${path}[]`, name) };
      case 'object':
        return this._record(node, path, name);
      default:
        throw this._refuse(
          path,
          type === undefined ? 'its type is open (unknown, any)' : 'it only holds null',
          'Give the field a type: a text (a date is one here, as ISO 8601), a number, a boolean, a list, a record or a DTO class.',
        );
    }
  }

  /** A DTO with its fields, or a record of values by key. */
  private _record(node: Schema, path: string, name: string): PayloadShape {
    const more = node['additionalProperties'];
    const properties = node['properties'];
    const isOpen = more !== undefined && more !== false;
    if (properties === undefined) {
      if (typeof more !== 'object' || more === null || node['patternProperties'] !== undefined) {
        throw this._refuse(
          path,
          'it is an object of any fields',
          "Give it a DTO class, or a record of one value type: 'Record<string, number>'.",
        );
      }
      return { kind: 'map', values: this._slot(more, `${path}{}`, name) };
    }
    if (isOpen || node['patternProperties'] !== undefined) {
      throw this._refuse(
        path,
        'it takes fields its class does not declare',
        'Declare every field, or put the free ones into a record field of their own.',
      );
    }
    const record: RecordShape = { kind: 'record', name: this._nameOf(name), fields: [] };
    this._fill(record, node, path);
    return record;
  }

  /** Reads the fields of a class into its record. */
  private _fill(record: RecordShape, node: Schema, path: string): void {
    const required = Array.isArray(node['required']) ? (node['required'] as unknown[]) : [];
    for (const [name, schema] of Object.entries(this._object(node['properties']))) {
      const at = path === '' ? name : `${path}.${name}`;
      if (!NAME.test(name)) {
        throw this._refuse(
          at,
          'its name is not made of letters, digits and _',
          'Rename the field to a camelCase name.',
        );
      }
      const slot = this._slot(schema, at, `${record.name}_${name}`);
      const field: ShapeField = { ...slot, name, isOptional: !required.includes(name) };
      if (field.isOptional && field.isNullable) {
        throw this._refuse(
          at,
          'it may be missing and may be null, which are one value there',
          'Let it be missing (| undefined) or null (| null), not both.',
        );
      }
      record.fields.push(field);
    }
  }

  /** A union: only `null` beside one type, or literals of one type. */
  private _union(members: readonly unknown[], path: string, name: string): ShapeSlot {
    const isNull = (m: unknown): boolean => {
      const node = this._object(m);
      return node['type'] === 'null' || ('const' in node && node['const'] === null);
    };
    const others = members.filter((m) => !isNull(m));
    const slots = others.map((m) => this._slot(m, path, name));
    const [first, ...rest] = slots;
    if (first === undefined) {
      throw this._refuse(path, 'it only holds null', 'Give the field a type.');
    }
    const isSame =
      ['text', 'integer', 'number', 'boolean'].includes(first.shape.kind) &&
      rest.every((s) => s.shape.kind === first.shape.kind);
    if (rest.length > 0 && !isSame) {
      throw this._ambiguous(path);
    }
    const isNullable = others.length < members.length || slots.some((s) => s.isNullable);
    return { ...first, isNullable };
  }

  /** The shape of a list of values: their one type. */
  private _values(values: readonly unknown[], path: string): ShapeSlot {
    const kinds = new Set(
      values
        .filter((v) => v !== null)
        .map((v) =>
          typeof v === 'number' ? (Number.isSafeInteger(v) ? 'integer' : 'number') : typeof v,
        ),
    );
    const isNullable = values.includes(null);
    if (kinds.size === 2 && kinds.has('integer') && kinds.has('number')) {
      return { shape: { kind: 'number' }, isNullable, path };
    }
    const [kind] = kinds;
    if (kinds.size !== 1) {
      throw this._ambiguous(path);
    }
    if (kind === 'string') {
      return { shape: { kind: 'text' }, isNullable, path };
    }
    if (kind === 'integer' || kind === 'number' || kind === 'boolean') {
      return { shape: { kind }, isNullable, path };
    }
    throw this._ambiguous(path);
  }

  /** The record of a class that holds itself, read once. */
  private _keptOf(def: string, path: string): RecordShape {
    let record = this._kept.get(def);
    if (record === undefined) {
      record = {
        kind: 'record',
        name: this._nameOf(`${topicName.recordOf(this._event.topic)}_${def}`),
        fields: [],
      };
      // Known before its fields are read: one of them refers to it again.
      this._kept.set(def, record);
      this._fill(record, this._object(this._schema.defs[def]), path);
    }
    return record;
  }

  /** A name no other record has. */
  private _nameOf(wanted: string): string {
    let name = wanted;
    for (let count = 2; this._names.has(name); count++) {
      name = `${wanted}_${String(count)}`;
    }
    this._names.add(name);
    return name;
  }

  private _object(node: unknown): Schema {
    return typeof node === 'object' && node !== null ? (node as Schema) : {};
  }

  private _ambiguous(path: string): DeveloperError {
    return this._refuse(
      path,
      'it is a union of several types',
      'Give the field one type (with | null or | undefined), or an optional field per member of the union.',
    );
  }

  private _refuse(path: string, reason: string, fix: string): DeveloperError {
    return unmappedField.of(this._event, path, reason, fix);
  }
}
