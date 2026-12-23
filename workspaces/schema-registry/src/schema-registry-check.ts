import { DeveloperError, logger, type TypeInput } from '@leyyo/core';
import {
  brokerPayloadChecks,
  producers,
  type BrokerCheckedPayload,
  type BrokerPayloadCheck,
  type BrokerPublishedEvent,
} from '@leyyo/broker';
import { JSON_SCHEMA_DIALECT, SchemaBuilder } from '@leyyo/doc';
import type { z } from '@leyyo/rule-zod';
import type { BrokerSchemaRegistryOptions } from './config/broker-schema-registry.config.ts';
import { BrokerSchemaForeignError } from './errors/broker-schema-foreign.error.ts';
import { BrokerSchemaIdInvalidError } from './errors/broker-schema-id-invalid.error.ts';
import { BrokerSchemaRegistryAuthenticationError } from './errors/broker-schema-registry-authentication.error.ts';
import { BrokerSchemaRegistryUnavailableError } from './errors/broker-schema-registry-unavailable.error.ts';
import { BrokerSchemaTypeUnsupportedError } from './errors/broker-schema-type-unsupported.error.ts';
import { BrokerSchemaUnknownError } from './errors/broker-schema-unknown.error.ts';
import { SchemaInliner } from './schema-inliner.ts';
import { SchemaRegistryClient } from './schema-registry-client.ts';
import { schemaRegistryMetrics } from './schema-registry-metrics.ts';

/**
 * The header that carries the id of the schema of a message (`Schema-Id`, written in lowercase
 * like the broker's own headers).
 */
export const SCHEMA_ID_HEADER = 'schema-id';

/** The most schemas kept by id without `maxSchemas`. */
const MAX_SCHEMAS = 1000;
/** How long an id the registry does not know is remembered as unknown (`cas.1.5`). */
const UNKNOWN_TTL_MS = 300_000;

/** How long an id is believed to be outside a subject before the registry is asked again (`cas.1.5`). */
const FOREIGN_TTL_MS = 300_000;

const log = logger.named('leyyo.broker.schema.SchemaRegistryCheck');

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
   * @throws {DeveloperError} `leyyo.broker.schema.two-types`, `leyyo.broker.schema.no-type`.
   */
  prepare(events?: readonly BrokerPublishedEvent[]): Promise<void>;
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
  idOf(topic: string, dataVersion?: number): number | undefined;
  /** The subject of an event. */
  subjectOf(topic: string, dataVersion?: number): string;
}

/** A declared event with what was learned of it. */
interface Declared {
  readonly topic: string;
  readonly dataVersion: number;
  readonly subject: string;
  /** The JSON Schema as the text sent to the registry. */
  readonly schema: string;
  /** The types declared for the event; all of them give `schema`. */
  readonly types: TypeInput[];
  readonly source: string;
  id?: number;
  /** The registration under way, shared by the publishes that wait for it. */
  pending?: Promise<number>;
  isSubjectSet?: boolean;
  /**
   * The validator of the schema, made at the first publish of the event; `null` when zod cannot
   * read the schema (warned about once), so its payloads are not checked before they are sent.
   */
  validator?: z.ZodType | null;
}

class SchemaRegistryCheckImpl implements SchemaRegistryCheck {
  private readonly _declared = new Map<string, Declared>();
  /** The validators of the schemas read by id, the oldest first. */
  private readonly _validators = new Map<number, z.ZodType>();
  /** The reads of schemas under way, by id. */
  private readonly _reading = new Map<number, Promise<z.ZodType>>();
  /** The ids the registry did not know, with the time until which that is believed. */
  private readonly _unknown = new Map<number, number>();
  /** The subjects known to hold the schema of an id. */
  private readonly _subjects = new Map<number, Set<string>>();
  /** The reads of the subjects of an id under way. */
  private readonly _asking = new Map<number, Promise<void>>();
  /** The ids found outside a subject (`<id>\n<subject>`), with the time until which that is believed. */
  private readonly _foreign = new Map<string, number>();
  private _options: BrokerSchemaRegistryOptions | undefined;
  /** Whether the events were declared once. */
  private _isDeclared = false;
  private _client: SchemaRegistryClient | undefined;

  constructor(
    readonly name: string,
    private readonly _resolve: () => BrokerSchemaRegistryOptions,
    private readonly _own: readonly SchemaRegistryEvent[],
  ) {}

  async prepare(events: readonly BrokerPublishedEvent[] = []): Promise<void> {
    for (const declared of this._declare(events)) {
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
        declared.schema,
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

  async register(events: readonly BrokerPublishedEvent[] = []): Promise<void> {
    for (const declared of this._declare(events)) {
      await this._learn(declared, true);
    }
  }

  idOf(topic: string, dataVersion = 1): number | undefined {
    return this._declared.get(this._keyOf(topic, dataVersion))?.id;
  }

  subjectOf(topic: string, dataVersion = 1): string {
    const own = this._settings().subjectOf;
    if (own !== undefined) {
      return own(topic, dataVersion);
    }
    return dataVersion === 1 ? `${topic}-value` : `${topic}.v${String(dataVersion)}-value`;
  }

  async outgoing(
    topic: string,
    payload: BrokerCheckedPayload,
  ): Promise<Readonly<Record<string, string>>> {
    if (!this._isDeclared) {
      // Nothing told the check its events (a task, a process without `BrokerHost`): the
      // producers of the process are asked, and the event is registered by this publish.
      this._declare(producers.events().filter((e) => e.broker === this.name));
    }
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
    return { [SCHEMA_ID_HEADER]: String(await this._idOf(declared)) };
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
    const id = Number(carried);
    if (carried === undefined || !/^[1-9][0-9]*$/.test(carried) || !Number.isSafeInteger(id)) {
      schemaRegistryMetrics.failed(this.name, 'invalid-id');
      throw new BrokerSchemaIdInvalidError({
        connection: this.name,
        topic,
        ...(carried === undefined ? {} : { schemaId: carried.slice(0, 32) }),
      });
    }
    const schema = await this._validatorOf(topic, id);
    await this._checkSubject(topic, payload.dataVersion, id);
    await this._parse(schema, payload.data);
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
        schemas: this._validators.size,
        canPublish: cached === declared.length,
      },
    };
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
  private async _checkSubject(topic: string, dataVersion: number, id: number): Promise<void> {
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
    schemaRegistryMetrics.failed(this.name, 'foreign');
    throw new BrokerSchemaForeignError({
      connection: this.name,
      topic,
      subject,
      schemaId: id,
    });
  }

  /** Reads the subjects of an id into `_subjects`; an id the registry lost has none. */
  private async _readSubjects(topic: string, id: number): Promise<void> {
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
      const schema = this._schemaOf(event.type);
      const found = this._declared.get(key);
      if (found === undefined) {
        this._declared.set(key, {
          topic: event.topic,
          dataVersion: event.dataVersion,
          subject: this.subjectOf(event.topic, event.dataVersion),
          schema,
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
  private _schemaOf(type: TypeInput): string {
    const builder = new SchemaBuilder({ keepOtherSide: true });
    const schema = builder.of(type);
    const inlined = new SchemaInliner(builder.defs, builder.refPrefix).inline(schema);
    return JSON.stringify({
      $schema: JSON_SCHEMA_DIALECT,
      ...inlined.root,
      ...(Object.keys(inlined.defs).length === 0 ? {} : { $defs: inlined.defs }),
    });
  }

  /** The id of a declared event: kept, else registered or looked up once for every waiting publish. */
  private _idOf(declared: Declared): Promise<number> {
    if (declared.id !== undefined) {
      return Promise.resolve(declared.id);
    }
    declared.pending ??= this._learn(declared, false).finally(() => {
      delete declared.pending;
    });
    return declared.pending;
  }

  private async _learn(declared: Declared, isForced: boolean): Promise<number> {
    const { topic, subject, schema } = declared;
    const settings = this._settings();
    const registry = this._registry();
    let id: number;
    if (settings.shouldRegister === false && !isForced) {
      const found = await registry.lookup(topic, subject, schema);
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
      id = await registry.register(topic, subject, schema);
    }
    declared.id = id;
    log.debug('the schema of an event has its id', { broker: this.name, topic, subject, id });
    return id;
  }

  /** The validator of the schema of an id: kept, else read once for every waiting message. */
  private _validatorOf(topic: string, id: number): Promise<z.ZodType> {
    const kept = this._validators.get(id);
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

  private async _read(topic: string, id: number): Promise<z.ZodType> {
    const stored = await this._registry().byId(topic, id);
    if (stored === undefined) {
      this._forget(this._unknown);
      this._unknown.set(id, Date.now() + UNKNOWN_TTL_MS);
      throw this._unknownOf(topic, id);
    }
    if (stored.schemaType !== 'JSON') {
      schemaRegistryMetrics.failed(this.name, 'unsupported-type');
      throw new BrokerSchemaTypeUnsupportedError({
        connection: this.name,
        topic,
        schemaId: id,
        schemaType: stored.schemaType.slice(0, 32),
      });
    }
    const { z } = await import('@leyyo/rule-zod');
    let validator: z.ZodType;
    try {
      validator = z.fromJSONSchema(
        JSON.parse(stored.schema) as Parameters<typeof z.fromJSONSchema>[0],
      );
    } catch (e) {
      schemaRegistryMetrics.failed(this.name, 'unsupported-type');
      throw BrokerSchemaTypeUnsupportedError.from(e, {
        connection: this.name,
        topic,
        schemaId: id,
        schemaType: 'JSON',
      });
    }
    this._forget(this._validators);
    this._validators.set(id, validator);
    return validator;
  }

  private _unknownOf(topic: string, id: number): BrokerSchemaUnknownError {
    schemaRegistryMetrics.failed(this.name, 'unknown');
    return new BrokerSchemaUnknownError({ connection: this.name, topic, schemaId: id });
  }

  private _keyOf(topic: string, dataVersion: number): string {
    return `${topic}\n${String(dataVersion)}`;
  }

  /** The options, read once at the first use (the config is loaded by then). */
  private _settings(): BrokerSchemaRegistryOptions {
    this._options ??= this._resolve();
    return this._options;
  }

  private _registry(): SchemaRegistryClient {
    this._client ??= new SchemaRegistryClient(this.name, this._settings());
    return this._client;
  }
}

/** The schema registry checks of the brokers of the process. */
export interface SchemaRegistryChecks {
  /**
   * A check of its own for one broker: every broker keeps its events, ids and schemas apart.
   * `resolve` gives the options at the first use.
   */
  create(
    name: string,
    resolve: () => BrokerSchemaRegistryOptions,
    events: readonly SchemaRegistryEvent[],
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
    resolve: () => BrokerSchemaRegistryOptions,
    events: readonly SchemaRegistryEvent[],
  ): SchemaRegistryCheck {
    return new SchemaRegistryCheckImpl(name, resolve, events);
  }

  find(name = 'main'): SchemaRegistryCheck | undefined {
    const check = brokerPayloadChecks.find(name);
    return check instanceof SchemaRegistryCheckImpl ? check : undefined;
  }
}

/** The schema registry checks of the brokers of the process. */
export const schemaRegistryChecks: SchemaRegistryChecks = new SchemaRegistryChecksImpl();
