import { DeveloperError } from '@leyyo/core';
import type * as Avsc from 'avsc';
import type * as Protobufjs from 'protobufjs';

/**
 * The libraries of the binary formats, optional peers loaded on their first use: a service that
 * writes and reads JSON only never loads them, nor has to install them.
 */
interface SchemaLibrary {
  /** `avsc`, for Avro. */
  avro(): Promise<typeof Avsc>;
  /** `protobufjs`, for Protobuf. */
  protobuf(): Promise<typeof Protobufjs>;
}

class SchemaLibraryImpl implements SchemaLibrary {
  private _avro: Promise<typeof Avsc> | undefined;
  private _protobuf: Promise<typeof Protobufjs> | undefined;

  avro(): Promise<typeof Avsc> {
    this._avro ??= this._load('avsc', '^5.7.9', 'Avro', () => import('avsc'));
    return this._avro;
  }

  protobuf(): Promise<typeof Protobufjs> {
    this._protobuf ??= this._load('protobufjs', '^8.8.1', 'Protobuf', () => import('protobufjs'));
    return this._protobuf;
  }

  /** Loads a CommonJS library: its exports are the default one of the module. */
  private async _load<T extends object>(
    name: string,
    range: string,
    format: string,
    load: () => Promise<T>,
  ): Promise<T> {
    try {
      const loaded = await load();
      return (loaded as { readonly default?: T }).default ?? loaded;
    } catch (e) {
      throw new DeveloperError(
        'leyyo.broker.schema.no-library',
        `${format} payloads need the package ${name}`,
        {
          package: name,
          format,
          error: e instanceof Error ? e.name : typeof e,
          hint: `${name} is an optional peer of @leyyo/broker-schema-registry: it is loaded only by a service that writes or reads ${format}.`,
          fix: `npm install ${name}@${range}`,
        },
      );
    }
  }
}

/** The libraries of the binary formats. */
export const schemaLibrary: SchemaLibrary = new SchemaLibraryImpl();
