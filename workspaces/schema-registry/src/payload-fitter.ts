import { BrokerSchemaPayloadUnfitError } from './errors/broker-schema-payload-unfit.error.ts';
import type { RecordShape, ShapeSlot } from './payload-shape.ts';

/** What a format asks of the values its encoder gets. */
export interface FitRules {
  /** How a missing field is given: as `null` (Avro), or not at all (Protobuf). */
  readonly missing: 'null' | 'left-out';
  /** The largest whole number its library writes and reads exactly, either sign. */
  readonly maxInteger: number;
}

/**
 * Checks a payload, in its JSON form, against its shape and gives it back as the encoder of a
 * format takes it. An encoder drops a field it does not know and rounds a number it cannot hold
 * without a word; here both are an error with the path of the value.
 */
export class PayloadFitter {
  /** Takes the name of the broker and the topic, for the errors, and the rules of the format. */
  constructor(
    private readonly _connection: string,
    private readonly _topic: string,
    private readonly _rules: FitRules,
  ) {}

  /**
   * The payload for the encoder.
   * @throws {BrokerSchemaPayloadUnfitError}
   */
  fit(record: RecordShape, data: unknown): Readonly<Record<string, unknown>> {
    return this._record(record, data, '');
  }

  private _record(
    record: RecordShape,
    data: unknown,
    path: string,
  ): Readonly<Record<string, unknown>> {
    const given = this._object(data, path);
    const out: [string, unknown][] = [];
    let known = 0;
    for (const field of record.fields) {
      const at = path === '' ? field.name : `${path}.${field.name}`;
      if (Object.hasOwn(given, field.name)) {
        known++;
        out.push([field.name, this._slot(field, given[field.name], at)]);
      } else if (!field.isOptional) {
        throw this._unfit(at, 'it is missing');
      } else if (this._rules.missing === 'null') {
        out.push([field.name, null]);
      }
    }
    if (known < Object.keys(given).length) {
      const names = new Set(record.fields.map((f) => f.name));
      const extra = Object.keys(given).find((k) => !names.has(k)) ?? '';
      const at = extra.slice(0, 64);
      throw this._unfit(path === '' ? at : `${path}.${at}`, 'its DTO does not declare it');
    }
    return Object.fromEntries(out);
  }

  private _slot(slot: ShapeSlot, value: unknown, path: string): unknown {
    const { shape } = slot;
    if (value === null) {
      if (slot.isNullable) {
        return null;
      }
      throw this._unfit(path, 'it is null');
    }
    switch (shape.kind) {
      case 'record':
        return this._record(shape, value, path);
      case 'list':
        if (!Array.isArray(value)) {
          throw this._unfit(path, 'it is no list');
        }
        return value.map((v: unknown, index) =>
          this._slot(shape.items, v, `${path}[${String(index)}]`),
        );
      case 'map':
        return Object.fromEntries(
          Object.entries(this._object(value, path)).map(([key, v]) => {
            this._checkText(key, path);
            return [key, this._slot(shape.values, v, `${path}.${key.slice(0, 64)}`)];
          }),
        );
      case 'integer':
        if (!Number.isSafeInteger(value) || Math.abs(value as number) > this._rules.maxInteger) {
          throw this._unfit(path, 'it is no whole number JavaScript holds exactly');
        }
        return value;
      case 'text':
      case 'number':
      case 'boolean':
        if (typeof value !== (shape.kind === 'text' ? 'string' : shape.kind)) {
          throw this._unfit(path, `it is no ${shape.kind}`);
        }
        if (typeof value === 'string') {
          this._checkText(value, path);
        }
        return value;
    }
  }

  /** A JSON text escapes half a surrogate pair; UTF-8 has no bytes for it. */
  private _checkText(value: string, path: string): void {
    if (!value.isWellFormed()) {
      throw this._unfit(path, 'its text holds half a surrogate pair');
    }
  }

  private _object(value: unknown, path: string): Readonly<Record<string, unknown>> {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) {
      throw this._unfit(path, 'it is no object');
    }
    return value as Readonly<Record<string, unknown>>;
  }

  private _unfit(path: string, reason: string): BrokerSchemaPayloadUnfitError {
    return new BrokerSchemaPayloadUnfitError({
      connection: this._connection,
      topic: this._topic,
      path: path === '' ? 'the payload' : path,
      reason,
    });
  }
}
