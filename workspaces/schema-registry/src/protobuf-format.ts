import type { Field, MapField, NamespaceBase, ReflectionObject, Root, Type } from 'protobufjs';
import { DeveloperError } from '@leyyo/core';
import type {
  BinaryFormat,
  MessagePick,
  PayloadReader,
  PayloadWriter,
  ReadPayload,
} from './binary-format.ts';
import { BrokerSchemaPayloadUnreadableError } from './errors/broker-schema-payload-unreadable.error.ts';
import { PayloadFitter } from './payload-fitter.ts';
import type { PayloadShape, RecordShape, ShapeField } from './payload-shape.ts';
import { schemaLibrary } from './schema-library.ts';
import { topicName } from './topic-name.ts';
import { unmappedField, type MappedEvent } from './unmapped-field.ts';

/** The library, as it is loaded. */
type Protobufjs = Awaited<ReturnType<typeof schemaLibrary.protobuf>>;

/** The number of a field given by the application, by the topic and the path of the field. */
export type FieldNumberOf = (topic: string, path: string) => number | undefined;

/** The whole numbers of JavaScript all fit into an `int64`. */
const RULES = { missing: 'left-out', maxInteger: Number.MAX_SAFE_INTEGER } as const;
/** The Protobuf form of each plain shape. */
const PLAIN = { text: 'string', integer: 'int64', number: 'double', boolean: 'bool' } as const;
/** The numbers a field gets by its name: 1 to 2^25 - 1, whose tag takes at most four bytes. */
const NUMBERS = 0x1ffffff;
/** The highest number of a field. */
const MAX_NUMBER = 0x1fffffff;
/** The numbers Protobuf keeps for itself. */
const RESERVED = { from: 19_000, to: 19_999 } as const;
/** The integer types of 64 bits, which the library reads as `Long`. */
const LONGS: ReadonlySet<string> = new Set(['int64', 'uint64', 'sint64', 'fixed64', 'sfixed64']);

/**
 * Protobuf (proto3), written and read with `protobufjs`, which reads the `.proto` text the
 * registries keep. A field that may be missing is `optional`, so it is told from an empty one.
 *
 * The number of a field comes from its name (FNV-1a, 1 to 2^25 - 1), never from its place in the
 * DTO: a field added in the middle would otherwise move the numbers of the ones after it, and
 * readers with generated classes would take one field for another without an error.
 * @see Protocol Buffers Language Guide (proto 3)
 */
export class ProtobufFormat implements BinaryFormat {
  readonly schemaType = 'PROTOBUF';
  readonly contentType = 'application/protobuf';

  /** Takes the numbers the application gives fields itself. */
  constructor(private readonly _numberOf: FieldNumberOf | undefined) {}

  /**
   *
   */
  schemaOf(event: MappedEvent, record: RecordShape): string {
    const messages: string[] = [];
    const seen = new Set<RecordShape>();
    // The payload is the first message of the file, so its index is always 0.
    const waiting = [record];
    for (let next = waiting.shift(); next !== undefined; next = waiting.shift()) {
      if (!seen.has(next)) {
        seen.add(next);
        messages.push(this._message(event, next, waiting));
      }
    }
    const name = topicName.namespaceOf(event.topic);
    return ['syntax = "proto3";', ...(name === '' ? [] : [`package ${name};`]), ...messages]
      .join('\n\n')
      .concat('\n');
  }

  /**
   *
   */
  async writerOf(event: MappedEvent, record: RecordShape, schema: string): Promise<PayloadWriter> {
    const messages = this._messagesOf(await schemaLibrary.protobuf(), schema);
    const type = messages[0];
    if (type === undefined) {
      throw unmappedField.of(
        event,
        '',
        'its schema has no message',
        'Report it: this is a defect.',
      );
    }
    const fitter = new PayloadFitter(event.connection, event.topic, RULES);
    return {
      nameOrder: this._sorted(messages).indexOf(type),
      write: (data) => type.encode(fitter.fit(record, data)).finish(),
    };
  }

  /**
   *
   */
  async readerOf(schema: string): Promise<PayloadReader> {
    const messages = this._messagesOf(await schemaLibrary.protobuf(), schema);
    return (payload, about) => {
      const type = this._pick(messages, about);
      return this._read(type, type.decode(payload), about);
    };
  }

  /** A message with its fields; the records they hold are added to `waiting`. */
  private _message(event: MappedEvent, record: RecordShape, waiting: RecordShape[]): string {
    const numbers = new Map<number, string>();
    const lines = record.fields.map((field) => {
      const type = this._typeOf(event, field, waiting);
      const number = this._number(event, field);
      const taken = numbers.get(number);
      if (taken !== undefined) {
        throw this._badNumber(event, field.path, number, `${taken} has it already`);
      }
      numbers.set(number, field.name);
      // The JSON name of a field is its name in the DTO, whatever Protobuf would make of it.
      const isPlain = this._jsonNameOf(field.name) === field.name;
      const options = isPlain ? '' : ` [json_name = "${field.name}"]`;
      return `  ${type} ${field.name} = ${String(number)}${options};`;
    });
    return [`message ${record.name} {`, ...lines, '}'].join('\n');
  }

  /** The type of a field with its label. */
  private _typeOf(event: MappedEvent, field: ShapeField, waiting: RecordShape[]): string {
    const { shape, path } = field;
    if (field.isNullable) {
      throw unmappedField.of(
        event,
        path,
        'Protobuf has no null',
        'Let the field be missing (| undefined) instead of null.',
      );
    }
    if (shape.kind !== 'list' && shape.kind !== 'map') {
      return `${field.isOptional ? 'optional ' : ''}${this._itemOf(shape, waiting)}`;
    }
    if (field.isOptional) {
      throw unmappedField.of(
        event,
        path,
        `Protobuf does not tell a missing ${shape.kind} from an empty one`,
        'Make the field required, empty when there is nothing in it.',
      );
    }
    const item = shape.kind === 'list' ? shape.items : shape.values;
    if (item.isNullable) {
      throw unmappedField.of(
        event,
        item.path,
        'Protobuf has no null',
        'Leave the null items out of the DTO.',
      );
    }
    if (item.shape.kind === 'list' || item.shape.kind === 'map') {
      throw unmappedField.of(
        event,
        item.path,
        `a ${shape.kind} does not hold a ${item.shape.kind} in Protobuf`,
        'Put the inner one into a DTO class of its own.',
      );
    }
    const type = this._itemOf(item.shape, waiting);
    return shape.kind === 'list' ? `repeated ${type}` : `map<string, ${type}>`;
  }

  private _itemOf(
    shape: Exclude<PayloadShape, { readonly kind: 'list' | 'map' }>,
    waiting: RecordShape[],
  ): string {
    if (shape.kind !== 'record') {
      return PLAIN[shape.kind];
    }
    waiting.push(shape);
    return shape.name;
  }

  /** The number of a field: the application's, else one made of its name. */
  private _number(event: MappedEvent, field: ShapeField): number {
    const own = this._numberOf?.(event.topic, field.path);
    if (own !== undefined) {
      const isKept = own >= RESERVED.from && own <= RESERVED.to;
      if (!Number.isSafeInteger(own) || own < 1 || own > MAX_NUMBER || isKept) {
        throw this._badNumber(event, field.path, own, 'Protobuf does not take it');
      }
      return own;
    }
    let hash = 0x811c9dc5;
    for (const byte of Buffer.from(field.name, 'utf8')) {
      hash = Math.imul(hash ^ byte, 0x01000193) >>> 0;
    }
    const number = (hash % NUMBERS) + 1;
    return number >= RESERVED.from && number <= RESERVED.to ? number + 1000 : number;
  }

  private _badNumber(
    event: MappedEvent,
    path: string,
    number: number,
    reason: string,
  ): DeveloperError {
    return new DeveloperError(
      'leyyo.broker.schema.field-number',
      `The field ${path} of ${event.topic} cannot have the Protobuf number ${String(number)}: ${reason}`,
      {
        connection: event.connection,
        topic: event.topic,
        field: path,
        number,
        reason,
        hint: 'A field gets its number from its name, or from fieldNumberOf of the options: 1 to 536870911 without 19000 to 19999, once per message.',
        fix: `Give the field a free number: fieldNumberOf: (topic, path) => (topic === '${event.topic}' && path === '${path}' ? 1 : undefined). Never change the number of a field that is in use.`,
      },
    );
  }

  /** The JSON name Protobuf gives a field: lowerCamelCase of its name. */
  private _jsonNameOf(name: string): string {
    return name.replaceAll(/_+(.?)/g, (_all, next: string) => next.toUpperCase());
  }

  /** The top-level messages of a `.proto` text, in the order of the file, resolved. */
  private _messagesOf(library: Protobufjs, schema: string): readonly Type[] {
    const root: Root = new library.Root();
    const file = library.parse(schema, root, { keepCase: true });
    for (const name of file.imports ?? []) {
      // The types of Google that come with the library; another import cannot be resolved here.
      const known = library.common.get(name);
      if (known?.nested !== undefined) {
        root.addJSON(known.nested);
      }
    }
    root.resolveAll();
    const own = file.package === undefined ? root : root.lookup(file.package);
    return this._typesIn(own as NamespaceBase | null);
  }

  /** The messages directly in a namespace or a message. */
  private _typesIn(parent: NamespaceBase | null): readonly Type[] {
    return (parent?.nestedArray ?? []).filter(
      (n: ReflectionObject): n is Type => 'fieldsArray' in n && 'encode' in n,
    );
  }

  /**
   * The message a wire format points at.
   * @throws {BrokerSchemaPayloadUnreadableError} When the file has none there.
   */
  private _pick(messages: readonly Type[], about: ReadPayload): Type {
    const pick: MessagePick = about.pick ?? { by: 'path', path: [0] };
    let found: Type | undefined;
    if (pick.by === 'path') {
      let level = messages;
      for (const [depth, index] of pick.path.entries()) {
        if (depth > 0 && found?.fieldsArray.some((f) => f.map) === true) {
          // A map is a nested message of its own to the compiler, which counts it; the text does
          // not say where, so an index beside one could name the wrong message.
          found = undefined;
          break;
        }
        found = level[index];
        level = found === undefined ? [] : this._typesIn(found);
      }
    } else {
      found = this._sorted(messages)[pick.index];
    }
    if (found === undefined) {
      throw this._unreadable(about, 'no-message');
    }
    return found;
  }

  /** Every message of the file by its full name; a map counts as the message it is compiled to. */
  private _sorted(messages: readonly Type[]): readonly (Type | undefined)[] {
    const named: [string, Type | undefined][] = [];
    const add = (types: readonly Type[]): void => {
      for (const type of types) {
        const name = type.fullName.replace(/^\./, '');
        named.push([name, type]);
        for (const field of type.fieldsArray.filter((f) => f.map)) {
          const entry = `_${field.name}`.replaceAll(/_+(.?)/g, (_all, next: string) =>
            next.toUpperCase(),
          );
          named.push([`${name}.${entry}Entry`, undefined]);
        }
        add(this._typesIn(type));
      }
    };
    add(messages);
    return named.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([, type]) => type);
  }

  /** A read message as its JSON form, by the names and defaults of its schema. */
  private _read(
    type: Type,
    message: object,
    about: ReadPayload,
  ): Readonly<Record<string, unknown>> {
    const given = message as Readonly<Record<string, unknown>>;
    const out: [string, unknown][] = [];
    for (const field of type.fieldsArray) {
      const isThere = Object.hasOwn(given, field.name);
      const held = given[field.name];
      if (field.map) {
        const { resolvedType, type: of } = field as unknown as MapField;
        out.push([
          field.jsonName,
          Object.fromEntries(
            Object.entries(isThere ? (held as object) : {}).map(([k, v]) => [
              k,
              this._value(of, resolvedType, v, about),
            ]),
          ),
        ]);
      } else if (field.repeated) {
        const items = isThere ? (held as readonly unknown[]) : [];
        out.push([
          field.jsonName,
          items.map((v) => this._value(field.type, field.resolvedType, v, about)),
        ]);
      } else if (isThere || !this._hasPresence(field)) {
        out.push([
          field.jsonName,
          this._value(field.type, field.resolvedType, isThere ? held : field.typeDefault, about),
        ]);
      }
    }
    return Object.fromEntries(out);
  }

  /** Whether a missing field is told from one with the empty value of its type. */
  private _hasPresence(field: Field): boolean {
    return (
      field.hasPresence || (field.resolvedType !== null && 'fieldsArray' in field.resolvedType)
    );
  }

  private _value(
    type: string,
    resolved: Field['resolvedType'],
    value: unknown,
    about: ReadPayload,
  ): unknown {
    if (resolved !== null && 'fieldsArray' in resolved) {
      return this._read(resolved, value as object, about);
    }
    if (resolved !== null) {
      return resolved.valuesById[value as number] ?? value;
    }
    if (value instanceof Uint8Array || type === 'bytes') {
      return Buffer.from(value as Uint8Array).toString('base64');
    }
    if (LONGS.has(type)) {
      const number = Number(String(value));
      if (!Number.isSafeInteger(number)) {
        // JSON and JavaScript hold whole numbers up to 2^53 - 1; this would be another one.
        throw this._unreadable(about, 'unsafe-integer');
      }
      return number;
    }
    return value;
  }

  private _unreadable(about: ReadPayload, reason: string): BrokerSchemaPayloadUnreadableError {
    const { connection, topic, schemaId } = about;
    return new BrokerSchemaPayloadUnreadableError({ connection, topic, schemaId, reason });
  }
}
