import { DeveloperError, tasks } from '@leyyo/core';
import type { ReplayOptions } from './base.ts';
import { brokers } from './pool.ts';

const TASK = 'broker.replay';

/** What `leyyo run broker.replay` was asked for. */
interface ReplayRequest {
  readonly topics: readonly string[];
  readonly broker: string | undefined;
  readonly options: ReplayOptions;
}

/**
 * The task `leyyo run broker.replay <topic>... [--broker <name>] [--limit <n>] [--idle-ms <ms>]`:
 * moves the dead letters of each topic back to it (`BrokerBase.replay`), on the broker of the
 * name (`main` by default), once the cause of the failures is fixed. With `--id <id>` (and
 * `--group <group>`) only that dead letter of the one topic named.
 */
export interface BrokerReplayTask {
  /**
   * Runs the task with the words that followed its name.
   * @throws {DeveloperError} `leyyo.broker.replay.invalid-argument`.
   */
  run(args: readonly string[]): Promise<void>;
}

class BrokerReplayTaskImpl implements BrokerReplayTask {
  async run(args: readonly string[]): Promise<void> {
    const request = this._parse(args);
    const broker = brokers.get(request.broker);
    for (const topic of request.topics) {
      const result = await broker.replay(topic, request.options);
      process.stdout.write(
        `broker.replay: ${String(result.moved)} dead letters moved back to ${result.topic}${
          result.expired > 0 ? `, ${String(result.expired)} past their deadline dropped` : ''
        }\n`,
      );
    }
  }

  private _parse(args: readonly string[]): ReplayRequest {
    const topics: string[] = [];
    let broker: string | undefined;
    let limit: number | undefined;
    let idleMs: number | undefined;
    let id: string | undefined;
    let group: string | undefined;
    for (let at = 0; at < args.length; at++) {
      const arg = args[at] ?? '';
      const [flag, inline] = arg.startsWith('--') ? arg.split('=', 2) : [arg, undefined];
      const value = (): string => {
        if (inline !== undefined) {
          return inline;
        }
        at++;
        return args[at] ?? '';
      };
      if (flag === '--broker') {
        broker = this._text(value(), arg);
      } else if (flag === '--limit') {
        limit = this._number(value(), arg);
      } else if (flag === '--id') {
        id = this._text(value(), arg);
      } else if (flag === '--group') {
        group = this._text(value(), arg);
      } else if (flag === '--idle-ms') {
        idleMs = this._number(value(), arg);
      } else if (arg !== '' && !arg.startsWith('--')) {
        topics.push(arg);
      } else {
        throw this._invalid(arg);
      }
    }
    if (topics.length === 0) {
      throw this._invalid('');
    }
    // One letter: never read as "the oldest of each topic" or "up to the limit".
    if (group !== undefined && id === undefined) {
      throw this._invalid('--group without --id');
    }
    if (id !== undefined && (topics.length > 1 || limit !== undefined || idleMs !== undefined)) {
      throw this._invalid('--id with several topics, --limit or --idle-ms');
    }
    return {
      topics,
      broker,
      options: {
        ...(limit === undefined ? {} : { limit }),
        ...(idleMs === undefined ? {} : { idleMs }),
        ...(id === undefined ? {} : { id }),
        ...(group === undefined ? {} : { group }),
      },
    };
  }

  private _text(value: string, arg: string): string {
    if (value === '' || value.startsWith('--')) {
      throw this._invalid(arg);
    }
    return value;
  }

  private _number(value: string, arg: string): number {
    const parsed = Number(this._text(value, arg));
    if (!Number.isSafeInteger(parsed) || parsed < 1) {
      throw this._invalid(`${arg} ${value}`);
    }
    return parsed;
  }

  private _invalid(arg: string): DeveloperError {
    return new DeveloperError(
      'leyyo.broker.replay.invalid-argument',
      arg === ''
        ? 'broker.replay needs the topic whose dead letters go back'
        : `broker.replay does not take ${arg}`,
      {
        argument: arg,
        hint: 'broker.replay takes topics (orders.order-created, not its .dlq), --broker <name> (main by default), --limit <n> and --idle-ms <ms> (positive integers), or one topic with --id <id of the letter or its event> and --group <group it failed in>.',
        fix: 'Run leyyo run broker.replay orders.order-created --limit 100, after the cause of the failures is fixed.',
      },
    );
  }
}

/** The task `broker.replay`. */
export const brokerReplayTask: BrokerReplayTask = new BrokerReplayTaskImpl();

// Defined once, when the package loads.
if (tasks.find(TASK) === undefined) {
  tasks.define({
    name: TASK,
    description: 'Moves the dead letters of topics back to them',
    run: (args) => brokerReplayTask.run(args),
  });
}
