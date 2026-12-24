import { DeveloperError } from '@leyyo/core';
import { producers } from '@leyyo/broker';
import { BrokerSchemaIncompatibleError } from './errors/broker-schema-incompatible.error.ts';
import type { SchemaBuildMode } from './schema-build-mode.ts';
import type { SchemaId } from './schema-id.ts';
import {
  schemaRegistryChecks,
  type EventSchema,
  type SchemaCompatibilityResult,
} from './schema-registry-check.ts';

/** What a build asks for. */
export interface SchemaBuildOptions {
  /** The broker whose events are taken; `main` when missing. */
  readonly broker?: string;
  /** `schemas` when missing, which needs no registry to be reachable. */
  readonly mode?: SchemaBuildMode;
}

/** What a build learned of one event. */
export interface SchemaBuildEvent extends EventSchema {
  /** What the registry said of it; missing in the mode `schemas`, and where it cannot compare. */
  readonly compatibility?: Pick<SchemaCompatibilityResult, 'isCompatible' | 'isNew' | 'messages'>;
  /** The id the registry gave it; only in the mode `register`. */
  readonly id?: SchemaId;
}

/** What a build learned of the events of a broker. */
export interface SchemaBuildResult {
  readonly broker: string;
  readonly mode: SchemaBuildMode;
  /** Whether no schema was found incompatible. */
  readonly isCompatible: boolean;
  readonly events: readonly SchemaBuildEvent[];
}

/**
 * The schemas of the events of a service for a build or a pipeline, as values: it prints nothing,
 * writes no file and ends no process. The modules of the application are loaded first, so their
 * `@Publish` methods and the setup of the registry are known; the broker is never connected.
 */
export interface SchemaRegistryBuild {
  /**
   * Gives the schemas of every event of a broker, and checks or registers them. An incompatible
   * schema is an answer (`isCompatible: false`), not an error; with `register` nothing is
   * registered then, where the registry compares first (`SchemaRegistryCheck.canCompare`). AWS Glue
   * does not: there the schemas before the incompatible one are registered.
   * @throws {DeveloperError} `leyyo.broker.schema.build.no-registry` for a broker without a setup;
   * `leyyo.broker.schema.no-comparison` for `check` where the registry cannot compare; what
   * `SchemaRegistryCheck.prepare` says of a DTO.
   * @throws {BrokerSchemaRegistryUnavailableError} When the registry cannot be asked.
   */
  run(options?: SchemaBuildOptions): Promise<SchemaBuildResult>;
}

class SchemaRegistryBuildImpl implements SchemaRegistryBuild {
  async run(options: SchemaBuildOptions = {}): Promise<SchemaBuildResult> {
    const { broker = 'main', mode = 'schemas' } = options;
    const check = schemaRegistryChecks.find(broker);
    if (check === undefined) {
      throw new DeveloperError(
        'leyyo.broker.schema.build.no-registry',
        `The broker ${broker} has no schema registry attached`,
        {
          connection: broker,
          hint: 'schemaRegistryBuild reads the events and the registry of a setup of @leyyo/broker-schema-registry in the loaded modules.',
          fix: `Load the module that attaches one: BrokerSchemaRegistry.create('${broker}').configure(BROKER_SCHEMA_REGISTRY_CONFIG).attach(), or name the broker that has one.`,
        },
      );
    }
    const published = producers.events().filter((e) => e.broker === broker);
    const schemas = check.schemas(published);
    if (mode === 'schemas') {
      return { broker, mode, isCompatible: true, events: schemas };
    }
    const compared =
      mode === 'check' || check.canCompare ? await check.compatibility(published) : [];
    const events = schemas.map((schema): SchemaBuildEvent => {
      const said = compared.find(
        (c) => c.topic === schema.topic && c.dataVersion === schema.dataVersion,
      );
      return said === undefined
        ? schema
        : {
            ...schema,
            compatibility: {
              isCompatible: said.isCompatible,
              isNew: said.isNew,
              messages: said.messages,
            },
          };
    });
    const isCompatible = compared.every((c) => c.isCompatible);
    if (mode === 'check' || !isCompatible) {
      return { broker, mode, isCompatible, events };
    }
    let refused: BrokerSchemaIncompatibleError | undefined;
    try {
      await check.register(published);
    } catch (e) {
      if (!(e instanceof BrokerSchemaIncompatibleError)) {
        throw e;
      }
      refused = e;
    }
    return {
      broker,
      mode,
      isCompatible: refused === undefined,
      events: events.map((event) => {
        const id = check.idOf(event.topic, event.dataVersion);
        const isRefused = refused?.params['subject'] === event.subject;
        return {
          ...event,
          ...(id === undefined ? {} : { id }),
          ...(isRefused
            ? {
                compatibility: {
                  isCompatible: false,
                  isNew: false,
                  messages: refused?.params['messages'] as readonly string[],
                },
              }
            : {}),
        };
      }),
    };
  }
}

/** The schemas of the events of a service, for a build or a pipeline. */
export const schemaRegistryBuild: SchemaRegistryBuild = new SchemaRegistryBuildImpl();
