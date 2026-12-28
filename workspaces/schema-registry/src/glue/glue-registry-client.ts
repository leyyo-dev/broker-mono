import { DeveloperError, transportPolicy } from '@leyyo/core';
import { awsCredentials } from '@leyyo/cloud-aws';
import type { GlueClient, SchemaVersionStatus } from '@aws-sdk/client-glue';
import { BrokerSchemaIncompatibleError } from '../errors/broker-schema-incompatible.error.ts';
import { BrokerSchemaRegistryAuthenticationError } from '../errors/broker-schema-registry-authentication.error.ts';
import { BrokerSchemaRegistryUnavailableError } from '../errors/broker-schema-registry-unavailable.error.ts';
import { glueFrame } from '../glue-frame.ts';
import type { SchemaCompatibility } from '../schema-compatibility.ts';
import type { SchemaId } from '../schema-id.ts';
import type {
  CompatibilityAnswer,
  SchemaRegistryApi,
  StoredSchema,
  WireSchema,
} from '../schema-registry-api.ts';
import { schemaRegistryMetrics } from '../schema-registry-metrics.ts';
import { draft7Schema } from './draft7-schema.ts';
import type { GlueSchemaRegistryOptions } from '../config/glue-schema-registry.config.ts';
import { glueSdk } from './glue-sdk.ts';

/** The registry Glue gives every account. */
const DEFAULT_REGISTRY = 'default-registry';
/** How long one call may take without `timeoutMs`. */
const TIMEOUT_MS = 10_000;
/** How often and how long a version Glue still compares is asked about. */
const POLL_MS = 250;
const POLLS = 40;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
/** The names of the SDK's errors for refused or missing credentials, signatures or grants. */
const AUTH_NAMES: ReadonlySet<string> = new Set([
  'AccessDeniedException',
  'CredentialsProviderError',
  'ExpiredTokenException',
  'IncompleteSignature',
  'InvalidSignatureException',
  'MissingAuthenticationToken',
  'NotAuthorized',
  'UnrecognizedClientException',
]);

/** The SDK, as it is loaded. */
type Sdk = Awaited<ReturnType<typeof glueSdk.glue>>;

/** What a call is about, for its error. */
interface CallSubject {
  readonly op: string;
  readonly topic?: string;
  readonly subject?: string;
}

/** A version of a schema as Glue answers it. */
interface Version {
  readonly SchemaVersionId?: string | undefined;
  readonly Status?: SchemaVersionStatus | undefined;
}

/**
 * The AWS Glue Schema Registry through its SDK. A subject is a schema of Glue, an id the UUID of a
 * version of it. Glue compares a schema only when it is registered, and answers at once with a
 * version that is `PENDING`: it is asked again until it is `AVAILABLE` or a `FAILURE`.
 * @see AWS Glue Web API, Schema registry API
 */
export class GlueRegistryClient implements SchemaRegistryApi {
  readonly frame = glueFrame;
  readonly canCompare = false;
  private _client: Promise<GlueClient> | undefined;

  /** Takes the name of the broker and the options; the SDK is loaded at the first call. */
  constructor(
    private readonly _connection: string,
    private readonly _options: GlueSchemaRegistryOptions,
  ) {}

  /**
   *
   */
  subjectOf(topic: string, dataVersion: number): string {
    return dataVersion === 1 ? topic : `${topic}.v${String(dataVersion)}`;
  }

  /**
   *
   */
  parseId(text: string): string | undefined {
    return UUID.test(text) ? text.toLowerCase() : undefined;
  }

  /**
   *
   */
  async register(topic: string, subject: string, wire: WireSchema): Promise<string> {
    const about = { op: 'register', topic, subject };
    const SchemaDefinition = this._definitionOf(wire);
    const version = await this._call(about, async (sdk, client) => {
      const add = (): Promise<Version> =>
        client.send(
          new sdk.RegisterSchemaVersionCommand({
            SchemaId: this._schemaId(subject),
            SchemaDefinition,
          }),
          this._limit(),
        );
      try {
        return await add();
      } catch (e) {
        if (!this._is(e, 'EntityNotFoundException')) {
          throw e;
        }
      }
      try {
        const made = await client.send(
          new sdk.CreateSchemaCommand({
            RegistryId: { RegistryName: this._registry() },
            SchemaName: subject,
            DataFormat: wire.schemaType,
            // What the serializers of AWS create a schema with.
            Compatibility: this._levelOf(this._options.compatibility ?? 'backward'),
            SchemaDefinition,
          }),
          this._limit(),
        );
        return { SchemaVersionId: made.SchemaVersionId, Status: made.SchemaVersionStatus };
      } catch (e) {
        // Another instance made it meanwhile.
        if (!this._is(e, 'AlreadyExistsException')) {
          throw e;
        }
        return add();
      }
    });
    const id = await this._settled(about, version);
    schemaRegistryMetrics.registered(this._connection);
    return id;
  }

  /**
   *
   */
  async lookup(topic: string, subject: string, wire: WireSchema): Promise<string | undefined> {
    const about = { op: 'lookup', topic, subject };
    const found = await this._call(about, (sdk, client) =>
      this._found(
        client.send(
          new sdk.GetSchemaByDefinitionCommand({
            SchemaId: this._schemaId(subject),
            SchemaDefinition: this._definitionOf(wire),
          }),
          this._limit(),
        ),
      ),
    );
    schemaRegistryMetrics.lookup(this._connection, 'lookup');
    return found?.Status === 'AVAILABLE' ? this._idOf(about, found) : undefined;
  }

  /**
   *
   */
  async latestIdOf(topic: string, subject: string): Promise<string | undefined> {
    const about = { op: 'latest', topic, subject };
    const found = await this._call(about, (sdk, client) =>
      this._found(
        client.send(
          new sdk.GetSchemaVersionCommand({
            SchemaId: this._schemaId(subject),
            SchemaVersionNumber: { LatestVersion: true },
          }),
          this._limit(),
        ),
      ),
    );
    schemaRegistryMetrics.lookup(this._connection, 'lookup');
    return found === undefined ? undefined : this._idOf(about, found);
  }

  /**
   *
   */
  async byId(topic: string, id: SchemaId): Promise<StoredSchema | undefined> {
    const about = { op: 'read', topic };
    const found = await this._version(about, String(id));
    schemaRegistryMetrics.lookup(this._connection, 'read');
    if (found === undefined) {
      return undefined;
    }
    if (found.SchemaDefinition === undefined || found.DataFormat === undefined) {
      throw this._unexpected(about);
    }
    return { schema: found.SchemaDefinition, schemaType: found.DataFormat };
  }

  /**
   *
   */
  async subjectsOf(topic: string, id: SchemaId): Promise<readonly string[] | undefined> {
    const about = { op: 'subjects', topic };
    const found = await this._version(about, String(id));
    schemaRegistryMetrics.lookup(this._connection, 'subjects');
    if (found === undefined) {
      return undefined;
    }
    // arn:aws:glue:<region>:<account>:schema/<registry>/<schema>
    const [, registry, schema] = (found.SchemaArn ?? '').split('/');
    return registry === this._registry() && schema !== undefined ? [schema] : [];
  }

  /**
   *
   */
  async ping(): Promise<void> {
    await this._call({ op: 'ping' }, (sdk, client) =>
      client.send(
        new sdk.GetRegistryCommand({ RegistryId: { RegistryName: this._registry() } }),
        this._limit(),
      ),
    );
  }

  /**
   *
   */
  compatibility(topic: string, subject: string): Promise<CompatibilityAnswer> {
    return Promise.reject(
      new DeveloperError(
        'leyyo.broker.schema.no-comparison',
        'AWS Glue does not compare a schema without registering it',
        {
          connection: this._connection,
          topic,
          subject,
          hint: 'The API of the AWS Glue Schema Registry has no check of the compatibility: it compares a schema when a version is registered.',
          fix: 'Register instead (leyyo run broker.schema-check --register, or the mode register of schemaRegistryBuild): an incompatible schema fails it. Use a registry of a test account to try one first.',
        },
      ),
    );
  }

  /**
   *
   */
  async setCompatibility(
    topic: string,
    subject: string,
    compatibility: SchemaCompatibility,
  ): Promise<void> {
    const about = { op: 'config', topic, subject };
    const Compatibility = this._levelOf(compatibility);
    await this._call(about, async (sdk, client) => {
      const SchemaId = this._schemaId(subject);
      const schema = await this._found(
        client.send(new sdk.GetSchemaCommand({ SchemaId }), this._limit()),
      );
      // A schema that does not exist gets it when it is created.
      if (schema !== undefined && schema.Compatibility !== Compatibility) {
        await client.send(new sdk.UpdateSchemaCommand({ SchemaId, Compatibility }), this._limit());
      }
    });
  }

  /** The id of a version once Glue compared it. */
  private async _settled(about: CallSubject, version: Version): Promise<string> {
    const id = this._idOf(about, version);
    let status = version.Status;
    for (let poll = 0; status === 'PENDING' && poll < POLLS; poll++) {
      await new Promise((resolve) => setTimeout(resolve, POLL_MS));
      status = (await this._version(about, id))?.Status;
    }
    if (status === 'FAILURE') {
      schemaRegistryMetrics.failed(this._connection, 'incompatible');
      throw new BrokerSchemaIncompatibleError({
        connection: this._connection,
        topic: about.topic,
        subject: about.subject,
        messages: ['AWS Glue answered the status FAILURE for the version; it gives no reason'],
      });
    }
    if (status !== 'AVAILABLE') {
      throw this._unexpected(about, status);
    }
    return id;
  }

  /** A version by its id; `undefined` when Glue has none. */
  private _version(
    about: CallSubject,
    id: string,
  ): Promise<
    | {
        readonly SchemaDefinition?: string | undefined;
        readonly DataFormat?: string | undefined;
        readonly SchemaArn?: string | undefined;
        readonly Status?: SchemaVersionStatus | undefined;
      }
    | undefined
  > {
    return this._call(about, (sdk, client) =>
      this._found(
        client.send(new sdk.GetSchemaVersionCommand({ SchemaVersionId: id }), this._limit()),
      ),
    );
  }

  /** The answer of a call; `undefined` when what it asks for does not exist. */
  private async _found<T>(asked: Promise<T>): Promise<T | undefined> {
    try {
      return await asked;
    } catch (e) {
      if (this._is(e, 'EntityNotFoundException')) {
        return undefined;
      }
      throw e;
    }
  }

  /** Makes the calls of one question; what the SDK throws is mapped to the package's errors. */
  private async _call<T>(
    about: CallSubject,
    call: (sdk: Sdk, client: GlueClient) => Promise<T>,
  ): Promise<T> {
    const sdk = await glueSdk.glue();
    this._client ??= Promise.resolve(this._open(sdk));
    const client = await this._client;
    const startedAt = performance.now();
    try {
      return await call(sdk, client);
    } catch (e) {
      throw this._mapped(about, e);
    } finally {
      schemaRegistryMetrics.requested(
        this._connection,
        about.op,
        (performance.now() - startedAt) / 1000,
      );
    }
  }

  private _mapped(about: CallSubject, e: unknown): unknown {
    if (e instanceof DeveloperError) {
      return e;
    }
    const name = this._nameOf(e);
    const params = { connection: this._connection, ...about, failure: name };
    if (AUTH_NAMES.has(name)) {
      schemaRegistryMetrics.failed(this._connection, 'authentication');
      return BrokerSchemaRegistryAuthenticationError.from(e, params);
    }
    if (name === 'InvalidInputException' && about.op === 'register') {
      return new DeveloperError(
        'leyyo.broker.schema.refused-schema',
        `The schema registry does not take the schema of ${about.topic ?? ''}`,
        {
          ...params,
          hint: 'AWS Glue answered InvalidInputException: it could not read the schema, its name has a character Glue does not take, or the schema of this name has another data format.',
          fix: 'Check the DTO for a type Glue refuses, the name subjectOf gives (letters, digits, -, _, $, # and .), and whether the schema was made with another format; another format needs another name or data version.',
        },
      );
    }
    schemaRegistryMetrics.failed(this._connection, 'unavailable');
    return BrokerSchemaRegistryUnavailableError.from(e, params);
  }

  /**
   * The client of the SDK.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`,
   * `leyyo.cloud.aws.*` when the credential options don't fit together.
   */
  private _open(sdk: Sdk): GlueClient {
    const { region, endpoint, insecure } = this._options;
    if (endpoint !== undefined) {
      transportPolicy.check({
        kind: 'glue',
        name: this._connection,
        address: endpoint,
        tls: /^https:/i.test(endpoint.trim()) ? 'verified' : 'none',
        hasCredentials: false,
        insecure,
        setting:
          'BROKER_GLUE_SCHEMA_REGISTRY_ENDPOINT (https://), or BROKER_GLUE_SCHEMA_REGISTRY_INSECURE_REASON',
      });
    }
    const credentials = awsCredentials.sdkProviderOf(this._options);
    return new sdk.GlueClient({
      ...(region === undefined ? {} : { region }),
      ...(endpoint === undefined ? {} : { endpoint }),
      ...(credentials === undefined ? {} : { credentials }),
    });
  }

  /** The limit of one call. */
  private _limit(): { readonly abortSignal: AbortSignal } {
    return { abortSignal: AbortSignal.timeout(this._options.timeoutMs ?? TIMEOUT_MS) };
  }

  /** The text Glue gets: it reads JSON Schema up to draft-07. */
  private _definitionOf(wire: WireSchema): string {
    return wire.schemaType === 'JSON' ? draft7Schema.write(wire.schema) : wire.schema;
  }

  private _schemaId(subject: string): {
    readonly RegistryName: string;
    readonly SchemaName: string;
  } {
    return { RegistryName: this._registry(), SchemaName: subject };
  }

  private _registry(): string {
    return this._options.registry ?? DEFAULT_REGISTRY;
  }

  /** The compatibility as Glue names it: `BACKWARD_ALL` for `backward-transitive`. */
  private _levelOf(
    compatibility: SchemaCompatibility,
  ): 'BACKWARD' | 'BACKWARD_ALL' | 'FORWARD' | 'FORWARD_ALL' | 'FULL' | 'FULL_ALL' | 'NONE' {
    switch (compatibility) {
      case 'backward':
        return 'BACKWARD';
      case 'backward-transitive':
        return 'BACKWARD_ALL';
      case 'forward':
        return 'FORWARD';
      case 'forward-transitive':
        return 'FORWARD_ALL';
      case 'full':
        return 'FULL';
      case 'full-transitive':
        return 'FULL_ALL';
      case 'none':
        return 'NONE';
    }
  }

  private _idOf(about: CallSubject, version: Version): string {
    const id = version.SchemaVersionId;
    if (id === undefined || !UUID.test(id)) {
      throw this._unexpected(about);
    }
    return id.toLowerCase();
  }

  private _unexpected(about: CallSubject, status?: string): BrokerSchemaRegistryUnavailableError {
    schemaRegistryMetrics.failed(this._connection, 'unavailable');
    return new BrokerSchemaRegistryUnavailableError({
      connection: this._connection,
      ...about,
      reason: 'unexpected-answer',
      ...(status === undefined ? {} : { status }),
    });
  }

  private _is(e: unknown, name: string): boolean {
    return this._nameOf(e) === name;
  }

  private _nameOf(e: unknown): string {
    const name: unknown =
      typeof e === 'object' && e !== null ? (e as { readonly name?: unknown }).name : undefined;
    return typeof name === 'string' ? name : typeof e;
  }
}
