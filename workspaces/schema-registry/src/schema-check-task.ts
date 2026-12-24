import { DeveloperError, tasks } from '@leyyo/core';
import { producers } from '@leyyo/broker';
import { BrokerSchemaIncompatibleError } from './errors/broker-schema-incompatible.error.ts';
import { schemaRegistryChecks } from './schema-registry-check.ts';

const TASK = 'broker.schema-check';

/**
 * The task `leyyo run broker.schema-check [--broker <name>] [--register]`: asks the registry
 * whether the schema of every event the service publishes keeps the compatibility of its subject,
 * prints one line per event and fails when one does not; for a pipeline, before a deploy. With
 * `--register` the compatible schemas are registered too, for services that only look their ids
 * up (`shouldRegister: false`).
 */
export interface BrokerSchemaCheckTask {
  /**
   * Runs the task with the words that followed its name.
   * @throws {DeveloperError} `leyyo.broker.schema.check.invalid-argument`,
   * `leyyo.broker.schema.check.no-registry`.
   * @throws {BrokerSchemaIncompatibleError} For the first event whose schema is not compatible,
   * after every line is printed.
   */
  run(args: readonly string[]): Promise<void>;
}

class BrokerSchemaCheckTaskImpl implements BrokerSchemaCheckTask {
  async run(args: readonly string[]): Promise<void> {
    const { broker, shouldRegister } = this._parse(args);
    const check = schemaRegistryChecks.find(broker);
    if (check === undefined) {
      throw new DeveloperError(
        'leyyo.broker.schema.check.no-registry',
        `The broker ${broker} has no schema registry attached`,
        {
          connection: broker,
          hint: 'broker.schema-check asks the registry a setup of @leyyo/broker-schema-registry attached to the broker.',
          fix: `Attach one at start: BrokerSchemaRegistry.create('${broker}').configure(BROKER_SCHEMA_REGISTRY_CONFIG).attach(), or name the broker that has one with --broker.`,
        },
      );
    }
    const events = producers.events().filter((e) => e.broker === broker);
    if (shouldRegister && !check.canCompare) {
      // AWS Glue compares a schema only when it is registered.
      await check.register(events);
      process.stdout.write(
        `broker.schema-check: ${String(check.schemas(events).length)} schemas registered (the registry compares them when it takes them)\n`,
      );
      return;
    }
    const results = await check.compatibility(events);
    for (const result of results) {
      const state = result.isNew ? 'new' : result.isCompatible ? 'compatible' : 'INCOMPATIBLE';
      process.stdout.write(
        `broker.schema-check: ${result.subject} (${result.topic}, data version ${String(result.dataVersion)}): ${state}${
          result.messages.length > 0 ? `: ${result.messages.join('; ')}` : ''
        }\n`,
      );
    }
    const broken = results.find((r) => !r.isCompatible);
    if (broken !== undefined) {
      throw new BrokerSchemaIncompatibleError({
        connection: broker,
        topic: broken.topic,
        subject: broken.subject,
        messages: broken.messages,
      });
    }
    if (shouldRegister) {
      await check.register(events);
      process.stdout.write(`broker.schema-check: ${String(results.length)} schemas registered\n`);
    }
  }

  private _parse(args: readonly string[]): { broker: string; shouldRegister: boolean } {
    let broker = 'main';
    let shouldRegister = false;
    for (let at = 0; at < args.length; at++) {
      const arg = args[at] ?? '';
      const [flag, inline] = arg.split('=', 2);
      if (flag === '--broker') {
        const value = inline ?? args[++at] ?? '';
        if (value === '' || value.startsWith('--')) {
          throw this._invalid(arg);
        }
        broker = value;
      } else if (arg === '--register') {
        shouldRegister = true;
      } else {
        throw this._invalid(arg);
      }
    }
    return { broker, shouldRegister };
  }

  private _invalid(arg: string): DeveloperError {
    return new DeveloperError(
      'leyyo.broker.schema.check.invalid-argument',
      `broker.schema-check does not take ${arg}`,
      {
        argument: arg,
        hint: 'broker.schema-check takes --broker <name> (main by default) and --register.',
        fix: 'Run leyyo run broker.schema-check, or leyyo run broker.schema-check --broker events --register.',
      },
    );
  }
}

/** The task `broker.schema-check`. */
export const brokerSchemaCheckTask: BrokerSchemaCheckTask = new BrokerSchemaCheckTaskImpl();

// Defined once, when the package loads.
if (tasks.find(TASK) === undefined) {
  tasks.define({
    name: TASK,
    description: 'Checks the schemas of the published events against the schema registry',
    run: (args) => brokerSchemaCheckTask.run(args),
  });
}
