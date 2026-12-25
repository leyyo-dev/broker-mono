import type { SchemaCompatibility } from './schema-compatibility.ts';
import type { SchemaFrame } from './schema-frame.ts';
import type { SchemaId } from './schema-id.ts';

/** The schema of an event as the registry keeps it. */
export interface WireSchema {
  readonly schemaType: 'JSON' | 'AVRO' | 'PROTOBUF';
  readonly schema: string;
}

/** A schema the registry keeps under an id. */
export interface StoredSchema {
  readonly schema: string;
  /** `JSON`, `AVRO` or `PROTOBUF`; the API of Confluent leaves it out for Avro. */
  readonly schemaType: string;
}

/** What the registry says of a schema against the latest one of its subject. */
export interface CompatibilityAnswer {
  readonly isCompatible: boolean;
  /** The subject has no schema yet, so nothing can break. */
  readonly isNew: boolean;
  readonly messages: readonly string[];
}

/** What the check asks of a schema registry; one implementation per kind of registry. */
export interface SchemaRegistryApi {
  /** How a binary value names its schema for the clients of this registry. */
  readonly frame: SchemaFrame;
  /** Whether the registry compares a schema with those of its subject without registering it. */
  readonly canCompare: boolean;
  /** The subject of an event without `subjectOf` of the options. */
  subjectOf(topic: string, dataVersion: number): string;
  /** The id a header carries; `undefined` for a text that is none. */
  parseId(text: string): SchemaId | undefined;
  /**
   * Registers a schema under the subject and answers its id; the same schema again answers the
   * same id.
   * @throws {BrokerSchemaIncompatibleError} When the subject's compatibility refuses it.
   */
  register(topic: string, subject: string, wire: WireSchema): Promise<SchemaId>;
  /** The id of a schema registered under the subject; `undefined` when the subject lacks it. */
  lookup(topic: string, subject: string, wire: WireSchema): Promise<SchemaId | undefined>;
  /** The id of the latest version of a subject; `undefined` when it has none. */
  latestIdOf(topic: string, subject: string): Promise<SchemaId | undefined>;
  /** The schema of an id; `undefined` when the registry has none. */
  byId(topic: string, id: SchemaId): Promise<StoredSchema | undefined>;
  /** The subjects that hold the schema of an id; `undefined` when the registry has no such id. */
  subjectsOf(topic: string, id: SchemaId): Promise<readonly string[] | undefined>;
  /**
   * Asks the registry one cheap question, for the health check.
   * @throws {BrokerSchemaRegistryUnavailableError} When it does not answer.
   * @throws {BrokerSchemaRegistryAuthenticationError} When it refuses the credentials.
   */
  ping(): Promise<void>;
  /**
   * Whether the schema keeps the compatibility of its subject.
   * @throws {DeveloperError} `leyyo.broker.schema.no-comparison` without `canCompare`.
   */
  compatibility(topic: string, subject: string, wire: WireSchema): Promise<CompatibilityAnswer>;
  /** Sets the compatibility of a subject. */
  setCompatibility(
    topic: string,
    subject: string,
    compatibility: SchemaCompatibility,
  ): Promise<void>;
}
