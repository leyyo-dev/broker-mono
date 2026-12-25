// The Schema Registry API of AWS Glue on loopback, as far as the package calls it: the real AWS
// SDK talks to it, so the requests and the errors are those of the SDK.
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { randomUUID } from 'node:crypto';

interface GlueVersion {
  readonly id: string;
  readonly definition: string;
  status: string;
}
interface GlueSchema {
  readonly format: string;
  compatibility: string;
  readonly versions: GlueVersion[];
}
type Body = Readonly<Record<string, unknown>>;

export class GlueServer {
  /** The operations asked for, with their bodies. */
  readonly asked: { readonly op: string; readonly body: Body }[] = [];
  readonly schemas = new Map<string, GlueSchema>();
  /** The name of the error every call answers with, when set. */
  failure: string | undefined;
  /** The schemas that take no other version. */
  readonly frozen = new Set<string>();
  /** How many questions a new version stays `PENDING` for. */
  pending = 0;
  private _server: Server | undefined;

  /** Listens on a free port of loopback and gives its address. */
  async start(): Promise<string> {
    const server = createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on('data', (c: Buffer) => chunks.push(c));
      request.on('end', () => {
        const op = String(request.headers['x-amz-target']).split('.').pop() ?? '';
        const body = JSON.parse(Buffer.concat(chunks).toString() || '{}') as Body;
        this.asked.push({ op, body });
        const [status, answer] = this._answer(op, body);
        response.writeHead(status, { 'content-type': 'application/x-amz-json-1.1' });
        response.end(JSON.stringify(answer));
      });
    });
    this._server = server;
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    return `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`;
  }

  async stop(): Promise<void> {
    const server = this._server;
    server?.closeAllConnections();
    await new Promise((resolve) => {
      if (server === undefined) {
        resolve(undefined);
      } else {
        server.close(resolve);
      }
    });
  }

  /** The operations and the ids of schema versions the credentials have no grant for. */
  readonly denied = new Set<string>();

  /** The operations asked for since the last call. */
  ops(): string[] {
    return this.asked.splice(0).map((a) => a.op);
  }

  private _answer(op: string, body: Body): [number, unknown] {
    if (this.failure !== undefined) {
      return this._error(this.failure);
    }
    if (this.denied.has(op) || this.denied.has(String(body['SchemaVersionId']))) {
      return this._error('AccessDeniedException');
    }
    const name =
      (body['SchemaName'] as string | undefined) ??
      (body['SchemaId'] as { SchemaName?: string } | undefined)?.SchemaName ??
      '';
    const schema = this.schemas.get(name);
    const definition = String(body['SchemaDefinition']);
    switch (op) {
      case 'GetRegistry':
        return [200, { RegistryName: 'events' }];
      case 'CreateSchema': {
        if (schema !== undefined) {
          return this._error('AlreadyExistsException');
        }
        const made: GlueSchema = {
          format: String(body['DataFormat']),
          compatibility: String(body['Compatibility']),
          versions: [],
        };
        this.schemas.set(name, made);
        const version = this._add(name, made, definition);
        return [200, { SchemaVersionId: version.id, SchemaVersionStatus: version.status }];
      }
      case 'RegisterSchemaVersion': {
        if (schema === undefined) {
          return this._error('EntityNotFoundException');
        }
        const version =
          schema.versions.find((v) => v.definition === definition) ??
          this._add(name, schema, definition);
        return [200, { SchemaVersionId: version.id, Status: version.status }];
      }
      case 'GetSchemaByDefinition': {
        const version = schema?.versions.find((v) => v.definition === definition);
        return version === undefined
          ? this._error('EntityNotFoundException')
          : [200, { SchemaVersionId: version.id, Status: version.status }];
      }
      case 'GetSchemaVersion': {
        const number = body['SchemaVersionNumber'] as { LatestVersion?: boolean } | undefined;
        for (const [key, held] of this.schemas) {
          const version =
            number?.LatestVersion === true
              ? key === name
                ? held.versions.at(-1)
                : undefined
              : held.versions.find((v) => v.id === body['SchemaVersionId']);
          if (version !== undefined) {
            if (version.status === 'PENDING' && this.pending-- <= 1) {
              version.status = this.frozen.has(key) ? 'FAILURE' : 'AVAILABLE';
            }
            return [
              200,
              {
                SchemaVersionId: version.id,
                SchemaDefinition: version.definition,
                DataFormat: held.format,
                SchemaArn: `arn:aws:glue:eu-central-1:000000000000:schema/events/${key}`,
                Status: version.status,
              },
            ];
          }
        }
        return this._error('EntityNotFoundException');
      }
      case 'GetSchema':
        return schema === undefined
          ? this._error('EntityNotFoundException')
          : [200, { SchemaName: name, Compatibility: schema.compatibility }];
      case 'UpdateSchema':
        if (schema !== undefined) {
          schema.compatibility = String(body['Compatibility']);
        }
        return [200, { SchemaName: name }];
      default:
        return this._error('InvalidInputException');
    }
  }

  private _add(name: string, schema: GlueSchema, definition: string): GlueVersion {
    const status = this.pending > 0 ? 'PENDING' : this.frozen.has(name) ? 'FAILURE' : 'AVAILABLE';
    const version = { id: randomUUID(), definition, status };
    schema.versions.push(version);
    return version;
  }

  private _error(name: string): [number, unknown] {
    return [400, { __type: name, Message: 'refused' }];
  }
}
