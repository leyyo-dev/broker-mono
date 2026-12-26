// The Confluent Schema Registry REST API in memory, as far as the package calls it.
import { Field } from '@leyyo/core';
import type { MemoryHttpClientHandler } from '@leyyo/http/testing';

/** The payload of the events of the tests. */
export class OrderCreated {
  @Field('leyyo.core.PlainText')
  orderId!: string;

  @Field('leyyo.core.Integer')
  amount!: number;
}

/** The same event after a breaking change: the amount is a text. */
export class OrderCreatedChanged {
  @Field('leyyo.core.PlainText')
  orderId!: string;

  @Field('leyyo.core.PlainText')
  amount!: string;
}

/** A request the registry got. */
export interface RegistryCall {
  readonly method: string;
  readonly path: string;
  readonly authorization: string | undefined;
  readonly body: { readonly schema?: string; readonly schemaType?: string } | undefined;
}

/**
 * A registry in memory: `POST /subjects/{subject}/versions` (register, the same schema again
 * answers its id), `POST /subjects/{subject}` (lookup), `GET /schemas/ids/{id}`,
 * `GET /schemas/ids/{id}/subjects`, `GET /schemas/types`,
 * `POST /compatibility/subjects/{subject}/versions/latest` and `PUT /config/{subject}`, with the
 * error codes of the real API. A subject in `frozen` refuses every schema it does not hold (409).
 */
export class RegistryMemory {
  readonly asked: RegistryCall[] = [];
  /** The status every call answers with, when set; 0: no answer, the connection is refused. */
  failure: number | undefined;
  /** The `Authorization` header every call must carry, when set; 401 otherwise. */
  authorization: string | undefined;
  /** The subjects and ids the credentials have no grant for (403), though they are right. */
  readonly forbidden = new Set<string | number>();
  /** The schema ids whose reads the registry fails with 500, though it is up. */
  readonly broken = new Set<number>();
  /** Statuses the next reads of a schema by its id answer with, one each. */
  readonly failing: number[] = [];
  /** The subjects that take no new schema. */
  readonly frozen = new Set<string>();
  /** The compatibility set on each subject. */
  readonly config = new Map<string, string>();
  private readonly _schemas: { schema: string; schemaType: string | undefined }[] = [];
  private readonly _subjects = new Map<string, number[]>();

  readonly handler: MemoryHttpClientHandler = (request) => {
    const url = new URL(request.url);
    const text =
      request.body === undefined ? '' : new TextDecoder().decode(request.body as Uint8Array);
    const body = text === '' ? undefined : (JSON.parse(text) as RegistryCall['body']);
    const authorization = request.headers['Authorization'] ?? request.headers['authorization'];
    this.asked.push({
      method: request.method,
      path: url.pathname + url.search,
      authorization,
      body,
    });
    if (this.failure === 0) {
      throw new TypeError('fetch failed');
    }
    if (this.failure !== undefined) {
      return this._reply(this.failure, { message: 'down', error_code: this.failure });
    }
    if (this.authorization !== undefined && authorization !== this.authorization) {
      return this._reply(401, { message: 'Unauthorized', error_code: 401 });
    }
    const path = decodeURIComponent(url.pathname);
    const register = /^\/subjects\/([^/]+)\/versions$/.exec(path);
    const lookup = /^\/subjects\/([^/]+)$/.exec(path);
    const byId = /^\/schemas\/ids\/(\d+)$/.exec(path);
    const subjectsOf = /^\/schemas\/ids\/(\d+)\/subjects$/.exec(path);
    const compatibility = /^\/compatibility\/subjects\/([^/]+)\/versions\/latest$/.exec(path);
    const config = /^\/config\/([^/]+)$/.exec(path);
    const latest = /^\/subjects\/([^/]+)\/versions\/latest$/.exec(path);
    const asked = (lookup ?? latest)?.[1] ?? Number((byId ?? subjectsOf)?.[1]);
    if (this.forbidden.has(asked)) {
      return this._reply(403, { message: 'User is denied operation Read', error_code: 40301 });
    }
    if (byId !== null && this.broken.has(asked as number)) {
      return this._reply(500, { message: 'Error in the backend data store', error_code: 50001 });
    }
    const failing = byId === null ? undefined : this.failing.shift();
    if (failing !== undefined) {
      return this._reply(failing, { message: 'refused', error_code: failing });
    }
    const schema = body?.schema ?? '';
    if (request.method === 'POST' && register !== null) {
      const subject = register[1] ?? '';
      const found = this.idIn(subject, schema);
      if (found !== undefined) {
        return this._reply(200, { id: found });
      }
      if (this.frozen.has(subject)) {
        return this._reply(409, {
          message: `Schema being registered is incompatible with an earlier schema for subject "${subject}"`,
          error_code: 409,
        });
      }
      return this._reply(200, { id: this.add(subject, schema, body?.schemaType) });
    }
    if (request.method === 'GET' && register !== null) {
      const ids = this._subjects.get(register[1] ?? '');
      return ids === undefined
        ? this._reply(404, { message: 'Subject not found', error_code: 40401 })
        : this._reply(
            200,
            ids.map((_id, index) => index + 1),
          );
    }
    if (request.method === 'GET' && latest !== null) {
      const subject = latest[1] ?? '';
      const ids = this._subjects.get(subject) ?? [];
      const id = ids.at(-1);
      return id === undefined
        ? this._reply(404, { message: 'Subject not found', error_code: 40401 })
        : this._reply(200, {
            subject,
            id,
            version: ids.length,
            schema: this._schemas[id - 1]?.schema,
          });
    }
    if (request.method === 'POST' && lookup !== null) {
      const subject = lookup[1] ?? '';
      const found = this.idIn(subject, schema);
      return found === undefined
        ? this._reply(404, { message: 'Schema not found', error_code: 40403 })
        : this._reply(200, { subject, id: found, version: 1, schema });
    }
    if (request.method === 'GET' && byId !== null) {
      const stored = this._schemas[Number(byId[1]) - 1];
      return stored === undefined
        ? this._reply(404, { message: 'Schema not found', error_code: 40403 })
        : this._reply(200, {
            schema: stored.schema,
            ...(stored.schemaType === undefined ? {} : { schemaType: stored.schemaType }),
          });
    }
    if (request.method === 'GET' && subjectsOf !== null) {
      const id = Number(subjectsOf[1]);
      return this._schemas[id - 1] === undefined
        ? this._reply(404, { message: 'Schema not found', error_code: 40403 })
        : this._reply(
            200,
            [...this._subjects].filter(([, ids]) => ids.includes(id)).map(([subject]) => subject),
          );
    }
    if (request.method === 'GET' && path === '/schemas/types') {
      return this._reply(200, ['JSON', 'PROTOBUF', 'AVRO']);
    }
    if (request.method === 'POST' && compatibility !== null) {
      const subject = compatibility[1] ?? '';
      if (!this._subjects.has(subject)) {
        // As Apicurio Registry answers; Confluent's own answers 404 (40401).
        return this._reply(200, { is_compatible: true });
      }
      const isCompatible = !this.frozen.has(subject) || this.idIn(subject, schema) !== undefined;
      return this._reply(200, {
        is_compatible: isCompatible,
        ...(isCompatible ? {} : { messages: ['The declared type of amount was changed'] }),
      });
    }
    if (request.method === 'PUT' && config !== null) {
      const value = (body as { compatibility?: string } | undefined)?.compatibility ?? '';
      this.config.set(config[1] ?? '', value);
      return this._reply(200, { compatibility: value });
    }
    return this._reply(404, { message: 'HTTP 404 Not Found', error_code: 404 });
  };

  /** Puts a schema under a subject and gives its id; without a type it is Avro, as in the API. */
  add(subject: string, schema: string, schemaType?: string): number {
    // One id per schema, whatever subjects hold it, as the real registry gives.
    let id = this._schemas.findIndex((s) => s.schema === schema) + 1;
    if (id === 0) {
      this._schemas.push({ schema, schemaType });
      id = this._schemas.length;
    }
    this._subjects.set(subject, [...(this._subjects.get(subject) ?? []), id]);
    return id;
  }

  /** The id of a schema under a subject. */
  idIn(subject: string, schema: string): number | undefined {
    return (this._subjects.get(subject) ?? []).find(
      (id) => this._schemas[id - 1]?.schema === schema,
    );
  }

  /** The ids of the schemas of a subject, in the order they came. */
  idsOf(subject: string): readonly number[] {
    return this._subjects.get(subject) ?? [];
  }

  /** The schema of an id, parsed. */
  schemaOf(id: number): Record<string, unknown> {
    return JSON.parse(this._schemas[id - 1]?.schema ?? '{}') as Record<string, unknown>;
  }

  /** The calls whose path starts with `prefix`. */
  callsOf(method: string, prefix: string): readonly RegistryCall[] {
    return this.asked.filter((c) => c.method === method && c.path.startsWith(prefix));
  }

  private _reply(status: number, body: unknown): ReturnType<MemoryHttpClientHandler> {
    return {
      status,
      headers: { 'content-type': 'application/json' },
      body: new TextEncoder().encode(JSON.stringify(body)),
    };
  }
}
