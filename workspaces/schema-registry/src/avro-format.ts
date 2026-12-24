import type { Type } from 'avsc';
import type { BinaryFormat, PayloadReader, PayloadWriter } from './binary-format.ts';
import { PayloadFitter } from './payload-fitter.ts';
import type { PayloadShape, RecordShape, ShapeSlot } from './payload-shape.ts';
import { schemaLibrary } from './schema-library.ts';
import { topicName } from './topic-name.ts';
import type { MappedEvent } from './unmapped-field.ts';

/** A record of `avsc` as its fields are read. */
interface AvroRecordType {
  readonly fields: readonly {
    readonly name: string;
    readonly type: Type;
    defaultValue(): unknown;
  }[];
}

/** `avsc` takes a `long` up to 2^53 - 2, one below the largest safe integer. */
const RULES = { missing: 'null', maxInteger: Number.MAX_SAFE_INTEGER - 1 } as const;
/** The Avro form of each plain shape: a whole number is a `long`, any other a `double`. */
const PLAIN = { text: 'string', integer: 'long', number: 'double', boolean: 'boolean' } as const;

/**
 * Avro, written and read with `avsc`. A field that may be missing is `["null", T]` with the default
 * `null`, one that may be `null` the same union without a default; so reading, which has only the
 * writer's schema, leaves a `null` out for the first and gives it for the second.
 * @see Apache Avro 1.12 Specification
 */
class AvroFormat implements BinaryFormat {
  readonly schemaType = 'AVRO';
  readonly contentType = 'application/avro';

  schemaOf(event: MappedEvent, record: RecordShape): string {
    const namespace = topicName.namespaceOf(event.topic);
    const written = this._record(record, new Set());
    return JSON.stringify(
      typeof written === 'object' && namespace !== ''
        ? { type: 'record', name: record.name, namespace, ...written }
        : written,
    );
  }

  async writerOf(event: MappedEvent, record: RecordShape, schema: string): Promise<PayloadWriter> {
    const type = await this._typeOf(schema);
    const fitter = new PayloadFitter(event.connection, event.topic, RULES);
    return { write: (data) => type.toBuffer(fitter.fit(record, data)) };
  }

  async readerOf(schema: string): Promise<PayloadReader> {
    const type = await this._typeOf(schema);
    return (payload) =>
      this._read(
        type,
        type.fromBuffer(Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength)),
      );
  }

  private async _typeOf(schema: string): Promise<Type> {
    const avro = await schemaLibrary.avro();
    return avro.Type.forSchema(JSON.parse(schema) as Parameters<typeof avro.Type.forSchema>[0]);
  }

  /** The type of a shape; a record written already is named. */
  private _type(shape: PayloadShape, written: Set<RecordShape>): unknown {
    switch (shape.kind) {
      case 'record':
        return this._record(shape, written);
      case 'list':
        return { type: 'array', items: this._slot(shape.items, written) };
      case 'map':
        return { type: 'map', values: this._slot(shape.values, written) };
      case 'text':
      case 'integer':
      case 'number':
      case 'boolean':
        return PLAIN[shape.kind];
    }
  }

  private _slot(slot: ShapeSlot, written: Set<RecordShape>): unknown {
    const type = this._type(slot.shape, written);
    return slot.isNullable ? ['null', type] : type;
  }

  private _record(record: RecordShape, written: Set<RecordShape>): object | string {
    if (written.has(record)) {
      return record.name;
    }
    written.add(record);
    return {
      type: 'record',
      name: record.name,
      fields: record.fields.map((f) =>
        f.isOptional
          ? { name: f.name, type: ['null', this._type(f.shape, written)], default: null }
          : { name: f.name, type: this._slot(f, written) },
      ),
    };
  }

  /** A read value as the JSON form of its schema: plain objects, bytes as base64. */
  private _read(type: Type, value: unknown): unknown {
    if (value === null) {
      return null;
    }
    switch (type.typeName) {
      case 'record': {
        const given = value as Readonly<Record<string, unknown>>;
        const out: [string, unknown][] = [];
        for (const field of (type as unknown as AvroRecordType).fields) {
          const held = given[field.name];
          // Missing where the writer's schema says so: `null` is the default of the field.
          if (held !== null || field.defaultValue() !== null) {
            out.push([field.name, this._read(field.type, held)]);
          }
        }
        return Object.fromEntries(out);
      }
      case 'array': {
        const { itemsType } = type as unknown as { readonly itemsType: Type };
        return (value as readonly unknown[]).map((v) => this._read(itemsType, v));
      }
      case 'map': {
        const { valuesType } = type as unknown as { readonly valuesType: Type };
        return Object.fromEntries(
          Object.entries(value as object).map(([k, v]) => [k, this._read(valuesType, v)]),
        );
      }
      case 'union:unwrapped': {
        const { types } = type as unknown as { readonly types: readonly Type[] };
        const [only, ...others] = types.filter((t) => t.typeName !== 'null');
        return only === undefined || others.length > 0
          ? this._plain(value)
          : this._read(only, value);
      }
      default:
        return this._plain(value);
    }
  }

  /** A value whose type is not known here (a union of several): the same, by what it holds. */
  private _plain(value: unknown): unknown {
    if (value instanceof Uint8Array) {
      return Buffer.from(value).toString('base64');
    }
    if (Array.isArray(value)) {
      return value.map((v: unknown) => this._plain(v));
    }
    return typeof value === 'object' && value !== null
      ? Object.fromEntries(Object.entries(value).map(([k, v]) => [k, this._plain(v)]))
      : value;
  }
}

/** Avro payloads. */
export const avroFormat: BinaryFormat = new AvroFormat();
