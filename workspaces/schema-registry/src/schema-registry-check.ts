import { DeveloperError, logger, type TypeInput } from '@leyyo/core';
import {
  brokerPayloadChecks,
  producers,
  type BrokerCheckedPayload,
  type BrokerEncodedPayload,
  type BrokerPayloadBinary,
  type BrokerPayloadCarrier,
  type BrokerPayloadCheck,
  type BrokerPublishedEvent,
} from '@leyyo/broker';
import { JSON_SCHEMA_DIALECT, SchemaBuilder } from '@leyyo/doc';
import type { z } from '@leyyo/rule-zod';
import type { BinaryFormat, PayloadReader, PayloadWriter } from './binary-format.ts';
import { avroFormat } from './avro-format.ts';
import type { SchemaRegistryCheckOptions } from './config/schema-registry-check.config.ts';
import { BrokerSchemaForeignError } from './errors/broker-schema-foreign.error.ts';
import { BrokerSchemaIdInvalidError } from './errors/broker-schema-id-invalid.error.ts';
import { BrokerSchemaPayloadUnfitError } from './errors/broker-schema-payload-unfit.error.ts';
import { BrokerSchemaPayloadUnreadableError } from './errors/broker-schema-payload-unreadable.error.ts';
import { BrokerSchemaRegistryAuthenticationError } from './errors/broker-schema-registry-authentication.error.ts';
import { BrokerSchemaRegistryUnavailableError } from './errors/broker-schema-registry-unavailable.error.ts';
import { BrokerSchemaTypeUnsupportedError } from './errors/broker-schema-type-unsupported.error.ts';
import { BrokerSchemaUnknownError } from './errors/broker-schema-unknown.error.ts';
import { SchemaInliner, type InlinedSchema } from './schema-inliner.ts';
import { PayloadShaper } from './payload-shaper.ts';
import type { RecordShape } from './payload-shape.ts';
import { ProtobufFormat } from './protobuf-format.ts';
import type { SchemaFormat } from './schema-format.ts';
import type { SchemaId } from './schema-id.ts';
import type { SchemaRegistryApi, StoredSchema, WireSchema } from './schema-registry-api.ts';
import { schemaRegistryMetrics } from './schema-registry-metrics.ts';
import type { MappedEvent } from './unmapped-field.ts';
import { FQN } from './leyyo/namespace.ts';

/**
 * The header that carries the id of the schema of a message (`Schema-Id`, written in lowercase
 * like the broker's own headers).
 */
export const SCHEMA_ID_HEADER = 'schema-id';

/** The most schemas kept by id without `maxSchemas`. */
const MAX_SCHEMAS = 1000;
/** How long an id the registry does not know is remembered as unknown (`cas.1.5`). */
const UNKNOWN_TTL_MS = 300_000;

/** The statuses of a registry that takes no calls now, whatever it was asked. */
const DOWN_STATUSES: ReadonlySet<number> = new Set([429, 502, 503, 504]);

/** How long an id is believed to be outside a subject before the registry is asked again (`cas.1.5`). */
const FOREIGN_TTL_MS = 300_000;

/** A schema every registry reads, looked up to learn whether it lets the service ask a subject. */
const WITNESS: WireSchema = { schemaType: 'AVRO', schema: '"string"' };

const log = logger.named(FQN.of('SchemaRegistryCheck'));

/** An event whose schema the registry keeps: a topic and a data version with the type of its payload. */
export interface SchemaRegistryEvent {
  readonly topic: string;
  /** 1 when left out. */
  readonly dataVersion?: number;
  /** The type of the payload: a DTO class or a type expression of `@leyyo/core`. */
  readonly type: TypeInput;
}

/** What the registry says of the schema of one event, before a deploy. */
export interface SchemaCompatibilityResult {
  readonly topic: string;
  readonly dataVersion: number;
  readonly subject: string;
  readonly isCompatible: boolean;
  /** The subject has no schema yet. */
  readonly isNew: boolean;
  /** What the registry said of the difference; empty when compatible. */
  readonly messages: readonly string[];
}

/** The schema of one event as the registry gets it. */
export interface EventSchema {
  readonly topic: string;
  readonly dataVersion: number;
  readonly subject: string;
  readonly format: SchemaFormat;
  /** The text of the schema: JSON for JSON Schema and Avro, a `.proto` file for Protobuf. */
  readonly schema: string;
}

/** What the health check of a schema registry answers. */
export interface SchemaRegistryHealth {
  /** `UP` while the registry answers, `DOWN` otherwise. */
  readonly status: 'UP' | 'DOWN';
  readonly details: {
    /** `up`, `unreachable`, or `refused` when it does not take the credentials. */
    readonly registry: 'up' | 'unreachable' | 'refused';
    /** The declared events of the service. */
    readonly declared: number;
    /** The declared events whose id is kept: published without a call of the registry. */
    readonly cached: number;
    /** The schemas kept by id for received messages. */
    readonly schemas: number;
    /** Whether every declared event can be published without the registry (`cached` is `declared`). */
    readonly canPublish: boolean;
  };
}

/**
 * The payload check of one broker on a schema registry (`BrokerPayloadCheck` of `@leyyo/broker`),
 * with what a deploy pipeline asks of it.
 */
export interface SchemaRegistryCheck extends BrokerPayloadCheck {
  /** The name of the broker. */
  readonly name: string;
  /**
   * Takes the events of the `@Publish` methods (`producers.events()` of `@leyyo/broker`; called by
   * `BrokerHost` at bootstrap; without that call the first publish asks the producers of the
   * process itself and registers its own event only), sets the compatibility of their subjects when one is configured,
   * and registers their schemas (looks their ids up with `shouldRegister: false`). A registry that
   * cannot be reached is warned about once per event, and the event is registered by its first
   * publish.
   * @throws {BrokerSchemaIncompatibleError} For a schema its subject refuses.
   * @throws {BrokerSchemaUnknownError} With `shouldRegister: false`, for a schema the registry lacks.
   * @throws {BrokerSchemaRegistryAuthenticationError} When the registry refuses the credentials.
   * @throws {DeveloperError} `leyyo.broker.schema.two-types`, `leyyo.broker.schema.no-type`; for an
   * event written as Avro or Protobuf also `leyyo.broker.schema.unmapped-field`,
   * `leyyo.broker.schema.field-number`, `leyyo.broker.schema.no-library`,
   * `leyyo.broker.unsupported-bytes` and `leyyo.broker.structured-bytes`, all before the first call
   * of the registry.
   */
  prepare(events?: readonly BrokerPublishedEvent[], carrier?: BrokerPayloadCarrier): Promise<void>;
  /**
   * The schemas of the declared events (the given ones too) as the registry would get them; asks
   * the registry nothing. For a build that writes them next to its output.
   */
  schemas(events?: readonly BrokerPublishedEvent[]): readonly EventSchema[];
  /** Whether the registry compares a schema without registering it (`compatibility`). */
  readonly canCompare: boolean;
  /**
   * Asks the registry whether the schema of every declared event (the given ones too) keeps the
   * compatibility of its subject; registers and changes nothing. For a pipeline, before a deploy.
   * @throws {BrokerSchemaRegistryUnavailableError} When the registry cannot be asked.
   */
  compatibility(
    events?: readonly BrokerPublishedEvent[],
  ): Promise<readonly SchemaCompatibilityResult[]>;
  /**
   * Registers the schema of every declared event (the given ones too), whatever `shouldRegister`
   * says; for a pipeline that registers on behalf of services that only look their ids up.
   * @throws {BrokerSchemaIncompatibleError} For a schema its subject refuses.
   * @throws {BrokerSchemaRegistryUnavailableError} When the registry cannot be reached.
   */
  register(events?: readonly BrokerPublishedEvent[]): Promise<void>;
  /**
   * The health check of the registry (`broker-schema-registry-<name>`, not critical): asks it one
   * cheap question. While it does not answer the check is `DOWN` (the service `DEGRADED`, still
   * ready), and `canPublish` says whether every declared event has its id kept, so publishing
   * goes on without it.
   * @throws {DeveloperError} For a setup that cannot call the registry (no address).
   */
  health(): Promise<SchemaRegistryHealth>;
  /** The id of the schema of an event, once registered or looked up; `undefined` before. */
  idOf(topic: string, dataVersion?: number): SchemaId | undefined;
  /** The subject of an event. */
  subjectOf(topic: string, dataVersion?: number): string;
}

/** A declared event with what was learned of it. */
interface Declared {
  readonly topic: string;
  readonly dataVersion: number;
  readonly subject: string;
  /** The JSON Schema of the payload, whatever its format: what its data is checked against. */
  readonly schema: string;
  readonly format: SchemaFormat;
  /** The schema the registry gets. */
  readonly wire: WireSchema;
  /** How the payload is written, for Avro and Protobuf only. */
  readonly binary?: { readonly format: BinaryFormat; readonly record: RecordShape };
  /** The types declared for the event; all of them give `schema`. */
  readonly types: TypeInput[];
  readonly source: string;
  id?: SchemaId;
  /** The registration under way, shared by the publishes that wait for it. */
  pending?: Promise<SchemaId>;
  /** What writes the payloads of an event in a binary format, made once. */
  writer?: Promise<PayloadWriter>;
  isSubjectSet?: boolean;
  /**
   * The validator of the schema, made at the first publish of the event; `null` when zod cannot
   * read the schema (warned about once), so its payloads are not checked before they are sent.
   */
  validator?: z.ZodType | null;
}

/** A schema read by its id, with what was made of it. */
interface KeptSchema extends StoredSchema {
  /** For JSON. */
  validator?: z.ZodType;
  /** For Avro and Protobuf. */
  reader?: Promise<PayloadReader>;
}

/** What a dead letter topic ends with. */
const DEAD_LETTER_SUFFIX = '.dlq';

class SchemaRegistryCheckImpl implements SchemaRegistryCheck {
  readonly binary: BrokerPayloadBinary = {
    has: (topic, dataVersion) => this._isBinary(topic, dataVersion),
    encode: (topic, payload) => this._encode(topic, payload),
    decode: (topic, payload) => this._decode(topic, payload),
  };
  private readonly _declared = new Map<string, Declared>();
  /** The schemas read by id, the oldest first. */
  private readonly _schemas = new Map<SchemaId, KeptSchema>();
  /** The reads of schemas under way, by id. */
  private readonly _reading = new Map<SchemaId, Promise<KeptSchema>>();
  /** The ids the registry did not know, with the time until which that is believed. */
  private readonly _unknown = new Map<SchemaId, number>();
  /** The subjects known to hold the schema of an id. */
  private readonly _subjects = new Map<SchemaId, Set<string>>();
  /** The reads of the subjects of an id under way. */
  private readonly _asking = new Map<SchemaId, Promise<void>>();
  /** The failed reads that were the registry's, not of one schema id (`isSetupFailure`). */
  private readonly _outages = new WeakSet<BrokerSchemaRegistryUnavailableError>();
  /** The ids found outside a subject (`<id>\n<subject>`), with the time until which that is believed. */
  private readonly _foreign = new Map<string, number>();
  private _options: SchemaRegistryCheckOptions | undefined;
  /** Whether the events were declared once. */
  private _isDeclared = false;
  /** Whether one declared event at least is written in a binary format. */
  private _hasBinary = false;
  private _client: SchemaRegistryApi | undefined;
  private _protobuf: BinaryFormat | undefined;

  constructor(
    readonly name: string,
    private readonly _resolve: () => SchemaRegistryCheckOptions,
    private readonly _own: readonly SchemaRegistryEvent[],
    private readonly _connect: (options: SchemaRegistryCheckOptions) => SchemaRegistryApi,
  ) {}

  get canCompare(): boolean {
    return this._registry().canCompare;
  }

  async prepare(
    events: readonly BrokerPublishedEvent[] = [],
    carrier?: BrokerPayloadCarrier,
  ): Promise<void> {
    const all = this._declare(events);
    // Everything a developer has to fix is found before the registry is asked for anything.
    for (const declared of all) {
      if (declared.binary !== undefined) {
        carrier?.checkBytes(declared.topic);
        await this._writerOf(declared, declared.binary);
      }
    }
    for (const declared of all) {
      try {
        await this._idOf(declared);
      } catch (e) {
        if (!(e instanceof BrokerSchemaRegistryUnavailableError)) {
          throw e;
        }
        // As a broker that is down at start: the first publish of the event tries again.
        log.warn(
          'the schema registry is unavailable at start; the schema is left for its first publish',
          e,
          {
            broker: this.name,
            topic: declared.topic,
            subject: declared.subject,
          },
        );
      }
    }
  }

  async compatibility(
    events: readonly BrokerPublishedEvent[] = [],
  ): Promise<readonly SchemaCompatibilityResult[]> {
    const out: SchemaCompatibilityResult[] = [];
    for (const declared of this._declare(events)) {
      const answer = await this._registry().compatibility(
        declared.topic,
        declared.subject,
        declared.wire,
      );
      out.push({
        topic: declared.topic,
        dataVersion: declared.dataVersion,
        subject: declared.subject,
        ...answer,
      });
    }
    return out;
  }

  schemas(events: readonly BrokerPublishedEvent[] = []): readonly EventSchema[] {
    return this._declare(events).map((d) => ({
      topic: d.topic,
      dataVersion: d.dataVersion,
      subject: d.subject,
      format: d.format,
      schema: d.wire.schema,
    }));
  }

  async register(events: readonly BrokerPublishedEvent[] = []): Promise<void> {
    for (const declared of this._declare(events)) {
      await this._learn(declared, true);
    }
  }

  idOf(topic: string, dataVersion = 1): SchemaId | undefined {
    return this._declared.get(this._keyOf(topic, dataVersion))?.id;
  }

  subjectOf(topic: string, dataVersion = 1): string {
    const own = this._settings().subjectOf;
    if (own !== undefined) {
      return own(topic, dataVersion);
    }
    return this._registry().subjectOf(topic, dataVersion);
  }

  async outgoing(
    topic: string,
    payload: BrokerCheckedPayload,
  ): Promise<Readonly<Record<string, string>>> {
    this._declareOnce();
    const declared = this._declared.get(this._keyOf(topic, payload.dataVersion));
    if (declared === undefined) {
      if (this._settings().isRequired === true) {
        throw new DeveloperError(
          'leyyo.broker.schema.undeclared-event',
          `No schema is declared for ${topic} (data version ${String(payload.dataVersion)})`,
          {
            connection: this.name,
            topic,
            dataVersion: payload.dataVersion,
            hint: 'With isRequired every published message carries the id of its schema; this topic and data version have no @Publish method with a DTO and no .event(...) of the setup.',
            fix: `Publish it through a @Publish('${topic}') method with @Input(Dto), or declare it: BrokerSchemaRegistry.create('${this.name}').event('${topic}', Dto).`,
          },
        );
      }
      return {};
    }
    // A @Publish method that checked the data against a type of this very schema wrote the
    // message in the same turn: the same check a second time would find nothing new.
    const isChecked =
      payload.checkedType !== undefined && declared.types.includes(payload.checkedType);
    if (!isChecked && this._settings().shouldValidateOutgoing !== false) {
      await this._checkOutgoing(declared, payload.data);
    }
    if (declared.id !== undefined) {
      schemaRegistryMetrics.cacheHit(this.name, 'id');
    }
    const id = await this._idOf(declared);
    // A binary value carries the id itself, in the wire format of its registry.
    return declared.binary === undefined ? { [SCHEMA_ID_HEADER]: String(id) } : {};
  }

  async incoming(topic: string, payload: BrokerCheckedPayload): Promise<void> {
    const settings = this._settings();
    if (settings.shouldValidate !== true) {
      return;
    }
    const carried = payload.headers[SCHEMA_ID_HEADER];
    if (carried === undefined && settings.isRequired !== true) {
      // A publisher outside the registry: the handler's own @Input still checks the payload.
      return;
    }
    const id = carried === undefined ? undefined : this._registry().parseId(carried);
    if (id === undefined) {
      throw this._idInvalid(topic, carried?.slice(0, 40));
    }
    const schema = await this._validatorOf(
      topic,
      id,
      await this._ask(topic, payload.dataVersion, id, () =>
        this._schemaFor(topic, payload.dataVersion, id),
      ),
    );
    await this._ask(topic, payload.dataVersion, id, () =>
      this._checkSubject(topic, payload.dataVersion, id),
    );
    await this._parse(schema, payload.data);
  }

  isSetupFailure(error: unknown): boolean {
    // A developer error of the read is a library that is not installed or a wrong option.
    return (
      error instanceof BrokerSchemaRegistryAuthenticationError ||
      error instanceof DeveloperError ||
      (error instanceof BrokerSchemaRegistryUnavailableError && this._outages.has(error))
    );
  }

  async health(): Promise<SchemaRegistryHealth> {
    let registry: SchemaRegistryHealth['details']['registry'] = 'up';
    try {
      await this._registry().ping();
    } catch (e) {
      if (e instanceof BrokerSchemaRegistryAuthenticationError) {
        registry = 'refused';
      } else if (e instanceof BrokerSchemaRegistryUnavailableError) {
        registry = 'unreachable';
      } else {
        throw e;
      }
    }
    const declared = [...this._declared.values()];
    const cached = declared.filter((d) => d.id !== undefined).length;
    return {
      status: registry === 'up' ? 'UP' : 'DOWN',
      details: {
        registry,
        declared: declared.length,
        cached,
        schemas: this._schemas.size,
        canPublish: cached === declared.length,
      },
    };
  }

  /** Tells the check its events when nothing did (a task, a process without `BrokerHost`). */
  private _declareOnce(): void {
    if (!this._isDeclared) {
      // The producers of the process are asked, and an event is registered by its publish.
      this._declare(producers.events().filter((e) => e.broker === this.name));
    }
  }

  private _isBinary(topic: string, dataVersion: number): boolean {
    this._declareOnce();
    return (
      this._hasBinary && this._declared.get(this._keyOf(topic, dataVersion))?.binary !== undefined
    );
  }

  /** Writes the payload of a declared event in its binary format, the id of its schema first. */
  private async _encode(
    topic: string,
    payload: { readonly json: string; readonly dataVersion: number },
  ): Promise<BrokerEncodedPayload> {
    const declared = this._declared.get(this._keyOf(topic, payload.dataVersion));
    if (declared?.binary === undefined) {
      throw new DeveloperError(
        'leyyo.broker.schema.not-binary',
        `${topic} (data version ${String(payload.dataVersion)}) is not written in a binary format`,
        {
          connection: this.name,
          topic,
          dataVersion: payload.dataVersion,
          hint: 'encode is called by the broker for the events binary.has(...) names.',
          fix: `Set the format of the event: { formatOf: (topic) => (topic === '${topic}' ? 'avro' : undefined) }.`,
        },
      );
    }
    const writer = await this._writerOf(declared, declared.binary);
    const id = await this._idOf(declared);
    let bytes: Uint8Array;
    try {
      bytes = writer.write(JSON.parse(payload.json));
    } catch (e) {
      if (e instanceof BrokerSchemaPayloadUnfitError) {
        schemaRegistryMetrics.failed(this.name, 'invalid-payload');
      }
      throw e;
    }
    return {
      value: this._registry().frame.write(id, bytes, writer.nameOrder),
      contentType: declared.binary.format.contentType,
    };
  }

  /** What writes the payloads of an event; a failed load of its library is tried again. */
  private _writerOf(
    declared: Declared,
    { format, record }: NonNullable<Declared['binary']>,
  ): Promise<PayloadWriter> {
    declared.writer ??= format
      .writerOf(this._mappedOf(declared), record, declared.wire.schema)
      .catch((e: unknown) => {
        delete declared.writer;
        throw e;
      });
    return declared.writer;
  }

  /**
   * Reads a value in the wire format of the registry with the schema its id names: Avro, Protobuf,
   * or JSON a serializer of the registry's own framed.
   */
  private async _decode(
    topic: string,
    payload: Omit<BrokerCheckedPayload, 'data'> & { readonly value: Uint8Array },
  ): Promise<unknown> {
    const { frame } = this._registry();
    const framed = frame.read(payload.value);
    if (framed === undefined) {
      throw this._idInvalid(topic);
    }
    const { id } = framed;
    const kept = await this._ask(topic, payload.dataVersion, id, () =>
      this._schemaFor(topic, payload.dataVersion, id),
    );
    // The subject of a dead letter is that of its topic, checked when the message came first.
    const isChecked =
      this._settings().shouldValidate === true && !topic.endsWith(DEAD_LETTER_SUFFIX);
    if (isChecked) {
      await this._ask(topic, payload.dataVersion, id, () =>
        this._checkSubject(topic, payload.dataVersion, id),
      );
    }
    if (kept.schemaType === 'JSON') {
      const data = this._readable(
        topic,
        id,
        () => JSON.parse(Buffer.from(framed.payload).toString()) as unknown,
      );
      if (isChecked) {
        await this._parse(await this._validatorOf(topic, id, kept), data);
      }
      return data;
    }
    const about = { connection: this.name, topic, schemaId: id };
    const reader = await this._readerOf(topic, id, kept);
    if (kept.schemaType === 'AVRO') {
      return this._readable(topic, id, () => reader(framed.payload, about));
    }
    const picked = frame.pick(framed.payload);
    return this._readable(topic, id, () => {
      if (picked === undefined) {
        throw new BrokerSchemaPayloadUnreadableError({ ...about, reason: 'no-message' });
      }
      return reader(picked.payload, { ...about, pick: picked.pick });
    });
  }

  /** Reads bytes; whatever a library throws at them is the unreadable error. */
  private _readable(topic: string, id: SchemaId, read: () => unknown): unknown {
    try {
      return read();
    } catch (e) {
      schemaRegistryMetrics.failed(this.name, 'invalid-payload');
      if (e instanceof BrokerSchemaPayloadUnreadableError) {
        throw e;
      }
      throw BrokerSchemaPayloadUnreadableError.from(e, {
        connection: this.name,
        topic,
        schemaId: id,
        reason: 'malformed',
      });
    }
  }

  /** What reads the payloads of a schema, made once. */
  private _readerOf(topic: string, id: SchemaId, kept: KeptSchema): Promise<PayloadReader> {
    const format = [avroFormat, this._protobufFormat()].find(
      (f) => f.schemaType === kept.schemaType,
    );
    if (format === undefined) {
      return Promise.reject(this._unsupported(topic, id, kept.schemaType));
    }
    kept.reader ??= format.readerOf(kept.schema).catch((e: unknown) => {
      delete kept.reader;
      // Without its library it is the setup; anything else is a schema that cannot be read here,
      // such as one that refers to others.
      throw e instanceof DeveloperError ? e : this._unsupported(topic, id, kept.schemaType, e);
    });
    return kept.reader;
  }

  private _protobufFormat(): BinaryFormat {
    this._protobuf ??= new ProtobufFormat(this._settings().fieldNumberOf);
    return this._protobuf;
  }

  private _mappedOf(event: {
    readonly topic: string;
    readonly dataVersion: number;
    readonly format: SchemaFormat;
  }): MappedEvent {
    const { topic, dataVersion, format } = event;
    return { connection: this.name, topic, dataVersion, format };
  }

  private _idInvalid(topic: string, schemaId?: string): BrokerSchemaIdInvalidError {
    schemaRegistryMetrics.failed(this.name, 'invalid-id');
    return new BrokerSchemaIdInvalidError({
      connection: this.name,
      topic,
      ...(schemaId === undefined ? {} : { schemaId }),
    });
  }

  private _unsupported(
    topic: string,
    schemaId: SchemaId,
    schemaType: string,
    cause?: unknown,
  ): BrokerSchemaTypeUnsupportedError {
    schemaRegistryMetrics.failed(this.name, 'unsupported-type');
    const params = {
      connection: this.name,
      topic,
      schemaId,
      schemaType: schemaType.slice(0, 32),
    };
    return cause === undefined
      ? new BrokerSchemaTypeUnsupportedError(params)
      : BrokerSchemaTypeUnsupportedError.from(cause, params);
  }

  /**
   * Checks a payload against a validator: the validation error of `@leyyo/core` (422), one item
   * per broken rule with its path.
   */
  private async _parse(schema: z.ZodType, data: unknown): Promise<void> {
    const { validator } = await import('@leyyo/rule-zod');
    try {
      validator.parse(schema, data);
    } catch (e) {
      schemaRegistryMetrics.failed(this.name, 'invalid-payload');
      throw e;
    }
  }

  /**
   * Checks a payload about to be published against the schema of its event, in the form it is
   * sent (JSON): no call of the registry. The validator is made once per event, at its first
   * publish.
   */
  private async _checkOutgoing(declared: Declared, data: unknown): Promise<void> {
    if (declared.validator === undefined) {
      const { z } = await import('@leyyo/rule-zod');
      try {
        declared.validator = z.fromJSONSchema(
          JSON.parse(declared.schema) as Parameters<typeof z.fromJSONSchema>[0],
        );
      } catch (e) {
        declared.validator = null;
        log.warn(
          'the schema of an event cannot be read as a validator; its payloads are not checked before they are sent',
          e,
          { broker: this.name, topic: declared.topic, subject: declared.subject },
        );
      }
    }
    if (declared.validator === null) {
      return;
    }
    // As the consumer gets it: a Date is its text, an undefined field is gone.
    const text = JSON.stringify(data) as string | undefined;
    await this._parse(declared.validator, text === undefined ? undefined : JSON.parse(text));
  }

  /**
   * Refuses an id whose schema is not held by the subject of the topic and the data version. An
   * id the service itself registered for the event belongs without a question; else the registry
   * is asked once per id, and again after `FOREIGN_TTL_MS` for an id found outside the subject
   * (the same schema may be registered under it later).
   * @throws {BrokerSchemaForeignError}
   */
  private async _checkSubject(topic: string, dataVersion: number, id: SchemaId): Promise<void> {
    if (this._declared.get(this._keyOf(topic, dataVersion))?.id === id) {
      return;
    }
    const subject = this.subjectOf(topic, dataVersion);
    if (this._subjects.get(id)?.has(subject) === true) {
      return;
    }
    const key = `${String(id)}\n${subject}`;
    const until = this._foreign.get(key);
    if (until === undefined || until <= Date.now()) {
      this._foreign.delete(key);
      let asking = this._asking.get(id);
      if (asking === undefined) {
        asking = this._readSubjects(topic, id).finally(() => {
          this._asking.delete(id);
        });
        this._asking.set(id, asking);
      }
      await asking;
      if (this._subjects.get(id)?.has(subject) === true) {
        return;
      }
      this._forget(this._foreign);
      this._foreign.set(key, Date.now() + FOREIGN_TTL_MS);
    }
    throw this._foreignOf(topic, subject, id);
  }

  private _foreignOf(
    topic: string,
    subject: string,
    id: SchemaId,
    cause?: unknown,
  ): BrokerSchemaForeignError {
    schemaRegistryMetrics.failed(this.name, 'foreign');
    const params = { connection: this.name, topic, subject, schemaId: id };
    return cause === undefined
      ? new BrokerSchemaForeignError(params)
      : BrokerSchemaForeignError.from(cause, params);
  }

  /**
   * Reads something of the id of a received message; a failure that is the registry's, not of this
   * id, is kept in `_outages`, so its message waits.
   */
  private async _ask<T>(
    topic: string,
    dataVersion: number,
    id: SchemaId,
    read: () => Promise<T>,
  ): Promise<T> {
    try {
      return await read();
    } catch (e) {
      if (
        e instanceof BrokerSchemaRegistryUnavailableError &&
        (await this._isOutage(e, topic, dataVersion, id))
      ) {
        this._outages.add(e);
      }
      throw e;
    }
  }

  /**
   * Whether a failed read says that the registry is down. No answer, or one of a service that takes
   * no calls now (`DOWN_STATUSES`), does. Any other failure may be of this id alone, which would
   * hold its partition for good: then the registry is asked for something else, and it is down
   * when that fails too.
   */
  private async _isOutage(
    failure: BrokerSchemaRegistryUnavailableError,
    topic: string,
    dataVersion: number,
    id: SchemaId,
  ): Promise<boolean> {
    const { reason, status } = failure.params;
    if (
      (typeof status === 'number' && DOWN_STATUSES.has(status)) ||
      // The Confluent client gives every answer a reason, and a call without an answer none.
      (reason === undefined && failure.params['failure'] === undefined)
    ) {
      return true;
    }
    const other = [...this._schemas.keys()].findLast((k) => k !== id);
    try {
      if (other === undefined) {
        await this._registry().latestIdOf(topic, this._ownSubjectOf(topic, dataVersion));
      } else {
        await this._registry().byId(topic, other);
      }
      return false;
    } catch {
      return true;
    }
  }

  /** The schema a received message names. */
  private async _schemaFor(topic: string, dataVersion: number, id: SchemaId): Promise<KeptSchema> {
    const subject = this._ownSubjectOf(topic, dataVersion);
    if (
      !this._schemas.has(id) &&
      (this._foreign.get(`${String(id)}\n${subject}`) ?? 0) > Date.now()
    ) {
      throw this._foreignOf(topic, subject, id);
    }
    try {
      return await this._schemaById(topic, id);
    } catch (e) {
      return this._readRefused(e, topic, dataVersion, id);
    }
  }

  /** The subject of a topic; that of a dead letter topic is the one of its topic. */
  private _ownSubjectOf(topic: string, dataVersion: number): string {
    return this.subjectOf(this._eventTopicOf(topic), dataVersion);
  }

  /** The topic of the events of a topic: a dead letter topic holds those of its topic. */
  private _eventTopicOf(topic: string): string {
    return topic.endsWith(DEAD_LETTER_SUFFIX) ? topic.slice(0, -DEAD_LETTER_SUFFIX.length) : topic;
  }

  /**
   * Reads an id once more after a refusal, and tells what a second one means. A refusal in general
   * is the setup's (`isSetupFailure`: the message waits): a 401, and a 403 while nothing shows that
   * the credentials read schemas. The refusal is only of this id, a schema of another subject and
   * the fault of the message, when the id is known to belong elsewhere, or when the registry gives
   * another schema this process has read and answers about the subject of the topic now. A process
   * that has read none yet asks for one of the topic itself, by its id: the one this service
   * registered, else the latest version of the subject. A subject that has none holds no id at all.
   */
  private async _readRefused(
    refusal: unknown,
    topic: string,
    dataVersion: number,
    id: SchemaId,
  ): Promise<KeptSchema> {
    if (!this._isGrantMissing(refusal)) {
      throw refusal;
    }
    try {
      return await this._schemaById(topic, id);
    } catch (e) {
      if (!this._isGrantMissing(e)) {
        throw e;
      }
    }
    const subject = this._ownSubjectOf(topic, dataVersion);
    const subjects = this._subjects.get(id);
    const isElsewhere = subjects !== undefined && subjects.size > 0 && !subjects.has(subject);
    if (!isElsewhere) {
      // Each call throws when it is refused too: then the registry refuses more than this id.
      const other = [...this._schemas.keys()].at(-1);
      if (other === undefined) {
        const own =
          this._declared.get(this._keyOf(this._eventTopicOf(topic), dataVersion))?.id ??
          (await this._registry().latestIdOf(topic, subject));
        // A subject without a schema is an answer too: the id cannot be one of it.
        if (
          own !== undefined &&
          (own === id || (await this._registry().byId(topic, own)) === undefined)
        ) {
          throw refusal;
        }
      } else {
        await this._registry().byId(topic, other);
        await this._registry().lookup(topic, subject, WITNESS);
      }
    }
    this._forget(this._foreign);
    this._foreign.set(`${String(id)}\n${subject}`, Date.now() + FOREIGN_TTL_MS);
    throw this._foreignOf(topic, subject, id, refusal);
  }

  /** Whether the registry took the credentials and refused a grant (403; Glue: access denied). */
  private _isGrantMissing(error: unknown): boolean {
    return (
      error instanceof BrokerSchemaRegistryAuthenticationError &&
      (error.params['status'] === 403 || error.params['failure'] === 'AccessDeniedException')
    );
  }

  /** Reads the subjects of an id into `_subjects`; an id the registry lost has none. */
  private async _readSubjects(topic: string, id: SchemaId): Promise<void> {
    const subjects = await this._registry().subjectsOf(topic, id);
    this._forget(this._subjects);
    this._subjects.set(id, new Set(subjects ?? []));
  }

  /** Makes room in a kept map: the oldest entry goes when it is full. */
  private _forget<K>(kept: Map<K, unknown>): void {
    if (kept.size >= (this._settings().maxSchemas ?? MAX_SCHEMAS)) {
      const oldest: K | undefined = kept.keys().next().value;
      if (oldest !== undefined) {
        kept.delete(oldest);
      }
    }
  }

  /** The declared events: the setup's own and the given ones, each built once. */
  private _declare(events: readonly BrokerPublishedEvent[]): readonly Declared[] {
    this._isDeclared = true;
    const all = [
      ...this._own.map((e) => ({
        topic: e.topic,
        dataVersion: e.dataVersion ?? 1,
        type: e.type,
        source: 'the setup',
      })),
      ...events,
    ];
    for (const event of all) {
      const key = this._keyOf(event.topic, event.dataVersion);
      if (event.type === undefined) {
        if (this._settings().isRequired === true) {
          throw new DeveloperError(
            'leyyo.broker.schema.no-type',
            `${event.source} publishes ${event.topic} without a type of its payload`,
            {
              connection: this.name,
              topic: event.topic,
              source: event.source,
              hint: 'The schema of an event is made from the DTO of its @Publish method; without @Input (and without a recorded input) nothing describes the payload.',
              fix: `Add @Input(Dto) to ${event.source}.`,
            },
          );
        }
        log.warn('a @Publish method has no type of its payload; its messages carry no schema id', {
          broker: this.name,
          topic: event.topic,
          source: event.source,
        });
        continue;
      }
      const inlined = this._schemaOf(event.type);
      const schema = this._textOf(inlined);
      const found = this._declared.get(key);
      if (found === undefined) {
        this._declared.set(key, {
          topic: event.topic,
          dataVersion: event.dataVersion,
          subject: this.subjectOf(event.topic, event.dataVersion),
          schema,
          ...this._wireOf(event.topic, event.dataVersion, inlined, schema),
          types: [event.type],
          source: event.source,
        });
      } else if (found.schema === schema) {
        if (!found.types.includes(event.type)) {
          found.types.push(event.type);
        }
      } else {
        throw new DeveloperError(
          'leyyo.broker.schema.two-types',
          `${event.topic} (data version ${String(event.dataVersion)}) is declared with two different payload types`,
          {
            connection: this.name,
            topic: event.topic,
            dataVersion: event.dataVersion,
            sources: [found.source, event.source],
            hint: 'A topic and a data version have one schema; two @Publish methods (or a method and .event(...)) gave DTOs with different schemas.',
            fix: 'Publish the event with one DTO, or give the changed shape its own data version: @Publish(topic, { dataVersion: 2 }).',
          },
        );
      }
    }
    return [...this._declared.values()];
  }

  /**
   * The JSON Schema of a type as the text the registry keeps: the schema the AsyncAPI document of
   * `@leyyo/doc-asyncapi` writes for the payload of the message, every field kept (a message goes
   * both ways), with every class written where it is used instead of referred to by its name
   * (`SchemaInliner`). So the schema does not depend on the name of any class, the payload's or a
   * nested one's: a registry that compares two versions definition by definition would otherwise
   * see a renamed DTO as one definition gone and one new, and miss what changed inside (Apicurio
   * Registry 3.4 answered `is_compatible: true` then, and gave the renamed schema a new id).
   */
  private _schemaOf(type: TypeInput): InlinedSchema {
    const builder = new SchemaBuilder({ keepOtherSide: true });
    const schema = builder.of(type);
    return new SchemaInliner(builder.defs, builder.refPrefix).inline(schema);
  }

  /**
   * What the registry gets for an event and how its payload is written.
   * @throws {DeveloperError} `leyyo.broker.schema.unmapped-field`, `leyyo.broker.schema.field-number`.
   */
  private _wireOf(
    topic: string,
    dataVersion: number,
    inlined: InlinedSchema,
    text: string,
  ): Pick<Declared, 'format' | 'wire' | 'binary'> {
    const settings = this._settings();
    const format = settings.formatOf?.(topic, dataVersion) ?? settings.format ?? 'json';
    if (format === 'json') {
      return { format, wire: { schemaType: 'JSON', schema: text } };
    }
    const event = this._mappedOf({ topic, dataVersion, format });
    const record = new PayloadShaper(event, inlined).read();
    const binary = format === 'avro' ? avroFormat : this._protobufFormat();
    const schema = binary.schemaOf(event, record);
    this._hasBinary = true;
    return {
      format,
      wire: { schemaType: binary.schemaType, schema },
      binary: { format: binary, record },
    };
  }

  /** A JSON Schema as the text the registry keeps. */
  private _textOf(inlined: InlinedSchema): string {
    return JSON.stringify({
      $schema: JSON_SCHEMA_DIALECT,
      ...inlined.root,
      ...(Object.keys(inlined.defs).length === 0 ? {} : { $defs: inlined.defs }),
    });
  }

  /** The id of a declared event: kept, else registered or looked up once for every waiting publish. */
  private _idOf(declared: Declared): Promise<SchemaId> {
    if (declared.id !== undefined) {
      return Promise.resolve(declared.id);
    }
    declared.pending ??= this._learn(declared, false).finally(() => {
      delete declared.pending;
    });
    return declared.pending;
  }

  private async _learn(declared: Declared, isForced: boolean): Promise<SchemaId> {
    const { topic, subject, wire } = declared;
    const settings = this._settings();
    const registry = this._registry();
    let id: SchemaId;
    if (settings.shouldRegister === false && !isForced) {
      const found = await registry.lookup(topic, subject, wire);
      if (found === undefined) {
        schemaRegistryMetrics.failed(this.name, 'unknown');
        throw new BrokerSchemaUnknownError({ connection: this.name, topic, subject });
      }
      id = found;
    } else {
      if (settings.compatibility !== undefined && declared.isSubjectSet !== true) {
        await registry.setCompatibility(topic, subject, settings.compatibility);
        declared.isSubjectSet = true;
      }
      id = await registry.register(topic, subject, wire);
    }
    declared.id = id;
    log.debug('the schema of an event has its id', { broker: this.name, topic, subject, id });
    return id;
  }

  /** The schema of an id: kept, else read once for every waiting message. */
  private _schemaById(topic: string, id: SchemaId): Promise<KeptSchema> {
    const kept = this._schemas.get(id);
    if (kept !== undefined) {
      schemaRegistryMetrics.cacheHit(this.name, 'schema');
      return Promise.resolve(kept);
    }
    const until = this._unknown.get(id);
    if (until !== undefined) {
      if (until > Date.now()) {
        return Promise.reject(this._unknownOf(topic, id));
      }
      this._unknown.delete(id);
    }
    let reading = this._reading.get(id);
    if (reading === undefined) {
      reading = this._read(topic, id).finally(() => {
        this._reading.delete(id);
      });
      this._reading.set(id, reading);
    }
    return reading;
  }

  private async _read(topic: string, id: SchemaId): Promise<KeptSchema> {
    const stored = await this._registry().byId(topic, id);
    if (stored === undefined) {
      this._forget(this._unknown);
      this._unknown.set(id, Date.now() + UNKNOWN_TTL_MS);
      throw this._unknownOf(topic, id);
    }
    const kept: KeptSchema = { ...stored };
    this._forget(this._schemas);
    this._schemas.set(id, kept);
    return kept;
  }

  /**
   * The validator of a JSON Schema, made once.
   * @throws {BrokerSchemaTypeUnsupportedError} For another schema, or one zod cannot read.
   */
  private async _validatorOf(topic: string, id: SchemaId, kept: KeptSchema): Promise<z.ZodType> {
    if (kept.validator === undefined) {
      if (kept.schemaType !== 'JSON') {
        throw this._unsupported(topic, id, kept.schemaType);
      }
      const { z } = await import('@leyyo/rule-zod');
      try {
        kept.validator = z.fromJSONSchema(
          JSON.parse(kept.schema) as Parameters<typeof z.fromJSONSchema>[0],
        );
      } catch (e) {
        throw this._unsupported(topic, id, 'JSON', e);
      }
    }
    return kept.validator;
  }

  private _unknownOf(topic: string, id: SchemaId): BrokerSchemaUnknownError {
    schemaRegistryMetrics.failed(this.name, 'unknown');
    return new BrokerSchemaUnknownError({ connection: this.name, topic, schemaId: id });
  }

  private _keyOf(topic: string, dataVersion: number): string {
    return `${topic}\n${String(dataVersion)}`;
  }

  /** The options, read once at the first use (the config is loaded by then). */
  private _settings(): SchemaRegistryCheckOptions {
    this._options ??= this._resolve();
    return this._options;
  }

  private _registry(): SchemaRegistryApi {
    this._client ??= this._connect(this._settings());
    return this._client;
  }
}

/** The schema registry checks of the brokers of the process. */
export interface SchemaRegistryChecks {
  /**
   * A check of its own for one broker: every broker keeps its events, ids and schemas apart.
   * `resolve` gives the options at the first use, and `connect` the registry they name.
   */
  create(
    name: string,
    resolve: () => SchemaRegistryCheckOptions,
    events: readonly SchemaRegistryEvent[],
    connect: (options: SchemaRegistryCheckOptions) => SchemaRegistryApi,
  ): SchemaRegistryCheck;
  /**
   * The check of this package attached to the broker `name` (`main` by default); `undefined` when
   * the broker has none, or a payload check of another kind.
   */
  find(name?: string): SchemaRegistryCheck | undefined;
}

class SchemaRegistryChecksImpl implements SchemaRegistryChecks {
  create(
    name: string,
    resolve: () => SchemaRegistryCheckOptions,
    events: readonly SchemaRegistryEvent[],
    connect: (options: SchemaRegistryCheckOptions) => SchemaRegistryApi,
  ): SchemaRegistryCheck {
    return new SchemaRegistryCheckImpl(name, resolve, events, connect);
  }

  find(name = 'main'): SchemaRegistryCheck | undefined {
    const check = brokerPayloadChecks.find(name);
    return check instanceof SchemaRegistryCheckImpl ? check : undefined;
  }
}

/** The schema registry checks of the brokers of the process. */
export const schemaRegistryChecks: SchemaRegistryChecks = new SchemaRegistryChecksImpl();
