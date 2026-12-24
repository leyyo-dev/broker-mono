import { DeveloperError, tasks } from '@leyyo/core';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import type { SchemaFormat } from './schema-format.ts';
import { schemaRegistryBuild } from './schema-registry-build.ts';

const TASK = 'broker.schema-files';
/** Where the files go unless `--out` says otherwise, from the folder the task runs in. */
const OUT = 'dist/broker-schemas';
const EXTENSIONS: Readonly<Record<SchemaFormat, string>> = {
  json: 'json',
  avro: 'avsc',
  protobuf: 'proto',
};

/**
 * The task `leyyo run broker.schema-files [--broker <name>] [--out <dir>]`: writes the schema of
 * every event the service publishes to a file, `{topic}.v{dataVersion}.json` (`.avsc`, `.proto`),
 * for a pipeline that keeps them, compares them in a review or generates code for consumers in
 * another language. It asks the registry nothing; `broker.schema-check` compares and registers.
 */
export interface BrokerSchemaFilesTask {
  /**
   * Runs the task with the words that followed its name. Files of events that are gone stay.
   * @throws {DeveloperError} `leyyo.broker.schema.files.invalid-argument`,
   * `leyyo.broker.schema.build.no-registry`.
   */
  run(args: readonly string[]): Promise<void>;
}

class BrokerSchemaFilesTaskImpl implements BrokerSchemaFilesTask {
  async run(args: readonly string[]): Promise<void> {
    const { broker, out } = this._parse(args);
    const { events } = await schemaRegistryBuild.run({ broker });
    await mkdir(out, { recursive: true });
    for (const { topic, dataVersion, format, schema } of events) {
      const file = path.join(out, `${topic}.v${String(dataVersion)}.${EXTENSIONS[format]}`);
      await writeFile(file, schema.endsWith('\n') ? schema : `${schema}\n`);
      process.stdout.write(`${TASK}: ${file}\n`);
    }
    process.stdout.write(`${TASK}: ${String(events.length)} schemas written\n`);
  }

  private _parse(args: readonly string[]): { broker: string; out: string } {
    const given = { '--broker': 'main', '--out': OUT };
    for (let at = 0; at < args.length; at++) {
      const arg = args[at] ?? '';
      const [flag = '', inline] = arg.split('=', 2);
      const value = inline ?? args[++at] ?? '';
      if ((flag !== '--broker' && flag !== '--out') || value === '' || value.startsWith('--')) {
        throw new DeveloperError(
          'leyyo.broker.schema.files.invalid-argument',
          `broker.schema-files does not take ${arg}`,
          {
            argument: arg,
            hint: `broker.schema-files takes --broker <name> (main by default) and --out <dir> (${OUT} by default).`,
            fix: 'Run leyyo run broker.schema-files, or leyyo run broker.schema-files --broker events --out schemas.',
          },
        );
      }
      given[flag] = value;
    }
    return { broker: given['--broker'], out: given['--out'] };
  }
}

/** The task `broker.schema-files`. */
export const brokerSchemaFilesTask: BrokerSchemaFilesTask = new BrokerSchemaFilesTaskImpl();

// Defined once, when the package loads.
if (tasks.find(TASK) === undefined) {
  tasks.define({
    name: TASK,
    description: 'Writes the schemas of the published events to files',
    run: (args) => brokerSchemaFilesTask.run(args),
  });
}
