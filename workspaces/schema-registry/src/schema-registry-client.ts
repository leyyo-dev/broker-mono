import { DeveloperError } from '@leyyo/core';
import { HttpClient, httpClients, type HttpResponse } from '@leyyo/http';
import type { BrokerSchemaRegistryOptions } from './config/broker-schema-registry.config.ts';
import { BrokerSchemaIncompatibleError } from './errors/broker-schema-incompatible.error.ts';
import { BrokerSchemaRegistryAuthenticationError } from './errors/broker-schema-registry-authentication.error.ts';
import { BrokerSchemaRegistryUnavailableError } from './errors/broker-schema-registry-unavailable.error.ts';
import { confluentFrame } from './confluent-frame.ts';
import type { SchemaCompatibility } from './schema-compatibility.ts';
import type {
  CompatibilityAnswer,
  SchemaRegistryApi,
  StoredSchema,
  WireSchema,
} from './schema-registry-api.ts';
import type { SchemaId } from './schema-id.ts';
import { schemaRegistryMetrics } from './schema-registry-metrics.ts';

/** How long one call of the registry may take without `timeoutMs`. */
const TIMEOUT_MS = 10_000;

/** What the registry answers, the parts read. */
interface RegistryAnswer {
  readonly id?: unknown;
  readonly schema?: unknown;
  readonly schemaType?: unknown;
  readonly is_compatible?: unknown;
  readonly messages?: unknown;
  readonly message?: unknown;
}

/** What a call is about, for its error. */
interface CallSubject {
  readonly op: string;
  readonly topic?: string;
  readonly subject?: string;
}

/**
 * The calls of the Confluent Schema Registry REST API this package makes, through an `HttpClient`
 * of `@leyyo/http`: the application's own by name, else one made from the address and the
 * credentials. Every answer is mapped to the package's errors; no credential and no body of an
 * answer goes into their params.
 * @see Confluent Schema Registry API reference
 */
export class SchemaRegistryClient implements SchemaRegistryApi {
  readonly frame = confluentFrame;
  readonly canCompare = true;
  private _http: HttpClient | undefined;

  /** Takes the name of the broker and the options; the HTTP client is made at the first call. */
  constructor(
    private readonly _connection: string,
    private readonly _options: BrokerSchemaRegistryOptions,
  ) {}

  /**
   * Registers a schema under the subject and answers its id; the same schema again answers the
   * same id.
   * @throws {BrokerSchemaIncompatibleError} When the subject's compatibility refuses it (409).
   */
  async register(topic: string, subject: string, wire: WireSchema): Promise<number> {
    const about = { op: 'register', topic, subject };
    const reply = await this._call(about, (http) =>
      http.post<RegistryAnswer>(
        `/subjects/${encodeURIComponent(subject)}/versions`,
        { schemaType: wire.schemaType, schema: wire.schema },
        { query: { normalize: true }, shouldReturnErrorStatus: true },
      ),
    );
    if (reply.status === 409) {
      schemaRegistryMetrics.failed(this._connection, 'incompatible');
      throw new BrokerSchemaIncompatibleError({
        connection: this._connection,
        topic,
        subject,
        messages: this._messagesOf(reply.body?.message),
      });
    }
    if (reply.status === 422) {
      throw new DeveloperError(
        'leyyo.broker.schema.refused-schema',
        `The schema registry does not take the schema of ${topic}`,
        {
          connection: this._connection,
          topic,
          subject,
          schemaType: wire.schemaType,
          hint: `The registry answered 422: it could not read the schema of the DTO, or it does not know the schema type ${wire.schemaType}.`,
          fix: `Check that the registry supports ${wire.schemaType} (Confluent Platform 5.5 or later, Apicurio Registry through /apis/ccompat/v7), and the DTO for a type the registry refuses.`,
        },
      );
    }
    const id = this._idOf(this._ok(reply, about), about);
    schemaRegistryMetrics.registered(this._connection);
    return id;
  }

  /** The id of a schema registered under the subject; `undefined` when the subject lacks it. */
  async lookup(topic: string, subject: string, wire: WireSchema): Promise<number | undefined> {
    const about = { op: 'lookup', topic, subject };
    const reply = await this._call(about, (http) =>
      http.post<RegistryAnswer>(
        `/subjects/${encodeURIComponent(subject)}`,
        { schemaType: wire.schemaType, schema: wire.schema },
        { query: { normalize: true }, shouldReturnErrorStatus: true },
      ),
    );
    const id = reply.status === 404 ? undefined : this._idOf(this._ok(reply, about), about);
    schemaRegistryMetrics.lookup(this._connection, 'lookup');
    return id;
  }

  /** The id of the latest version of a subject; `undefined` when it has none. */
  async latestIdOf(topic: string, subject: string): Promise<number | undefined> {
    const about = { op: 'latest', topic, subject };
    const reply = await this._call(about, (http) =>
      http.get<RegistryAnswer>(`/subjects/${encodeURIComponent(subject)}/versions/latest`, {
        shouldReturnErrorStatus: true,
      }),
    );
    const id = reply.status === 404 ? undefined : this._idOf(this._ok(reply, about), about);
    schemaRegistryMetrics.lookup(this._connection, 'lookup');
    return id;
  }

  /** The schema of an id; `undefined` when the registry has none. */
  async byId(topic: string, id: SchemaId): Promise<StoredSchema | undefined> {
    const about = { op: 'read', topic };
    const reply = await this._call(about, (http) =>
      http.get<RegistryAnswer>(`/schemas/ids/${String(id)}`, { shouldReturnErrorStatus: true }),
    );
    if (reply.status === 404) {
      schemaRegistryMetrics.lookup(this._connection, 'read');
      return undefined;
    }
    const body = this._ok(reply, about);
    if (typeof body.schema !== 'string') {
      throw this._unavailable(about, 'unexpected-answer');
    }
    schemaRegistryMetrics.lookup(this._connection, 'read');
    // The API leaves the type out for Avro, its first one.
    return {
      schema: body.schema,
      schemaType: typeof body.schemaType === 'string' ? body.schemaType : 'AVRO',
    };
  }

  /**
   * The subjects that hold the schema of an id (`GET /schemas/ids/{id}/subjects`); `undefined`
   * when the registry has no such id.
   */
  async subjectsOf(topic: string, id: SchemaId): Promise<readonly string[] | undefined> {
    const about = { op: 'subjects', topic };
    const reply = await this._call(about, (http) =>
      http.get<RegistryAnswer>(`/schemas/ids/${String(id)}/subjects`, {
        shouldReturnErrorStatus: true,
      }),
    );
    if (reply.status === 404) {
      schemaRegistryMetrics.lookup(this._connection, 'subjects');
      return undefined;
    }
    const body: unknown = this._ok(reply, about);
    if (!Array.isArray(body)) {
      throw this._unavailable(about, 'unexpected-answer');
    }
    schemaRegistryMetrics.lookup(this._connection, 'subjects');
    return body.filter((s): s is string => typeof s === 'string');
  }

  /**
   * Asks the registry one cheap question, for the health check: the schema types it serves
   * (`GET /schemas/types`), which reads no subject and no schema.
   * @throws {BrokerSchemaRegistryUnavailableError} When it does not answer with 2xx.
   * @throws {BrokerSchemaRegistryAuthenticationError} When it refuses the credentials.
   */
  async ping(): Promise<void> {
    const about = { op: 'ping' };
    const reply = await this._call(about, (http) =>
      http.get<RegistryAnswer>('/schemas/types', { shouldReturnErrorStatus: true }),
    );
    this._ok(reply, about);
  }

  /**
   * The subject of an event: `<topic>-value` for the data version 1, as Confluent's
   * `TopicNameStrategy`, and `<topic>.v<n>-value` for a later one.
   */
  subjectOf(topic: string, dataVersion: number): string {
    return dataVersion === 1 ? `${topic}-value` : `${topic}.v${String(dataVersion)}-value`;
  }

  /**
   *
   */
  parseId(text: string): number | undefined {
    const id = Number(text);
    return /^[1-9][0-9]*$/.test(text) && Number.isSafeInteger(id) ? id : undefined;
  }

  /** Whether the schema keeps the compatibility of its subject, against its latest schema. */
  async compatibility(
    topic: string,
    subject: string,
    wire: WireSchema,
  ): Promise<CompatibilityAnswer> {
    const about = { op: 'compatibility', topic, subject };
    // Asked first: for a subject they do not know, Confluent's registry and Apicurio's answer the
    // comparison with `is_compatible: true`; only the versions tell a new subject.
    const versions = await this._call(about, (http) =>
      http.get<RegistryAnswer>(`/subjects/${encodeURIComponent(subject)}/versions`, {
        shouldReturnErrorStatus: true,
      }),
    );
    if (
      versions.status === 404 ||
      (Array.isArray(versions.body) && versions.body.length === 0 && versions.status === 200)
    ) {
      // No subject or no version yet: the first schema breaks nothing.
      return { isCompatible: true, isNew: true, messages: [] };
    }
    this._ok(versions, about);
    const reply = await this._call(about, (http) =>
      http.post<RegistryAnswer>(
        `/compatibility/subjects/${encodeURIComponent(subject)}/versions/latest`,
        { schemaType: wire.schemaType, schema: wire.schema },
        { query: { verbose: true }, shouldReturnErrorStatus: true },
      ),
    );
    if (reply.status === 404) {
      // Deleted between the two calls.
      return { isCompatible: true, isNew: true, messages: [] };
    }
    const body = this._ok(reply, about);
    if (typeof body.is_compatible !== 'boolean') {
      throw this._unavailable(about, 'unexpected-answer');
    }
    return {
      isCompatible: body.is_compatible,
      isNew: false,
      messages: this._messagesOf(body.messages),
    };
  }

  /** Sets the compatibility of a subject. */
  async setCompatibility(
    topic: string,
    subject: string,
    compatibility: SchemaCompatibility,
  ): Promise<void> {
    const about = { op: 'config', topic, subject };
    const reply = await this._call(about, (http) =>
      http.put<RegistryAnswer>(
        `/config/${encodeURIComponent(subject)}`,
        { compatibility: compatibility.toUpperCase().replaceAll('-', '_') },
        { shouldReturnErrorStatus: true },
      ),
    );
    this._ok(reply, about);
  }

  /**
   * Makes the call; a failure without an answer (the network, a timeout, an open circuit) is the
   * unavailable error.
   */
  private async _call(
    about: CallSubject,
    call: (http: HttpClient) => Promise<HttpResponse<RegistryAnswer>>,
  ): Promise<HttpResponse<RegistryAnswer | null | undefined>> {
    const http = this._client();
    const startedAt = performance.now();
    try {
      return await call(http);
    } catch (e) {
      if (e instanceof DeveloperError) {
        throw e;
      }
      schemaRegistryMetrics.failed(this._connection, 'unavailable');
      throw BrokerSchemaRegistryUnavailableError.from(e, {
        connection: this._connection,
        ...about,
      });
    } finally {
      schemaRegistryMetrics.requested(
        this._connection,
        about.op,
        (performance.now() - startedAt) / 1000,
      );
    }
  }

  /** The body of a 2xx answer; any other status is an error of the registry. */
  private _ok(
    reply: HttpResponse<RegistryAnswer | null | undefined>,
    about: CallSubject,
  ): RegistryAnswer {
    if (reply.status === 401 || reply.status === 403) {
      schemaRegistryMetrics.failed(this._connection, 'authentication');
      throw new BrokerSchemaRegistryAuthenticationError({
        connection: this._connection,
        ...about,
        status: reply.status,
      });
    }
    if (reply.status < 200 || reply.status >= 300) {
      throw this._unavailable(about, 'error-status', reply.status);
    }
    return reply.body ?? {};
  }

  private _idOf(body: RegistryAnswer, about: CallSubject): number {
    if (typeof body.id !== 'number' || !Number.isSafeInteger(body.id) || body.id < 1) {
      throw this._unavailable(about, 'unexpected-answer');
    }
    return body.id;
  }

  private _unavailable(
    about: CallSubject,
    reason: string,
    status?: number,
  ): BrokerSchemaRegistryUnavailableError {
    schemaRegistryMetrics.failed(this._connection, 'unavailable');
    return new BrokerSchemaRegistryUnavailableError({
      connection: this._connection,
      ...about,
      reason,
      ...(status === undefined ? {} : { status }),
    });
  }

  /** What the registry said of a difference, as short texts. */
  private _messagesOf(said: unknown): readonly string[] {
    const list = Array.isArray(said) ? said : said === undefined || said === null ? [] : [said];
    return list
      .filter((m): m is string => typeof m === 'string')
      .slice(0, 20)
      .map((m) => m.slice(0, 500));
  }

  /**
   * The HTTP client: the application's by name (looked up at every call), else one of its own,
   * made once.
   * @throws {DeveloperError} `leyyo.broker.schema.no-address`,
   * `leyyo.broker.schema.two-credentials`, `leyyo.broker.schema.no-password`.
   */
  private _client(): HttpClient {
    const { client, url, user, password, token } = this._options;
    if (client !== undefined) {
      return httpClients.get(client);
    }
    if (this._http !== undefined) {
      return this._http;
    }
    const fields = { connection: this._connection };
    if (url === undefined) {
      throw new DeveloperError(
        'leyyo.broker.schema.no-address',
        `The schema registry of the broker ${this._connection} has no address`,
        {
          ...fields,
          hint: 'The registry is reached through its url, or through an HTTP client the application attached for it.',
          fix: "Set BROKER_SCHEMA_REGISTRY_URL (https://registry.example.com, or .../apis/ccompat/v7 for Apicurio), give { url } to .configure(...), or name an attached client: { client: 'registry' }.",
        },
      );
    }
    if (token !== undefined && (user !== undefined || password !== undefined)) {
      throw new DeveloperError(
        'leyyo.broker.schema.two-credentials',
        `The schema registry of the broker ${this._connection} has a token and a user`,
        {
          ...fields,
          hint: 'A request carries one Authorization header: Basic of the user and the password, or Bearer of the token.',
          fix: 'Keep BROKER_SCHEMA_REGISTRY_USER and BROKER_SCHEMA_REGISTRY_PASSWORD, or BROKER_SCHEMA_REGISTRY_TOKEN, not both.',
        },
      );
    }
    if ((user === undefined) !== (password === undefined)) {
      throw new DeveloperError(
        'leyyo.broker.schema.no-password',
        `The schema registry of the broker ${this._connection} has a user or a password, not both`,
        {
          ...fields,
          hint: 'HTTP Basic authentication needs the user and the password together.',
          fix: 'Set both BROKER_SCHEMA_REGISTRY_USER and BROKER_SCHEMA_REGISTRY_PASSWORD, or neither.',
        },
      );
    }
    const insecure = this._options.insecure;
    this._http = new HttpClient({
      name: `schema-registry-${this._connection}`,
      baseUrl: url,
      timeoutMs: this._options.timeoutMs ?? TIMEOUT_MS,
      // A third party: none of the call's context goes to it.
      audience: 'external',
      ...(user !== undefined && password !== undefined ? { basicAuth: { user, password } } : {}),
      ...(token === undefined
        ? {}
        : { signer: () => Promise.resolve({ Authorization: `Bearer ${token}` }) }),
      ...(insecure?.reason === undefined ? {} : { insecure }),
    });
    return this._http;
  }
}
