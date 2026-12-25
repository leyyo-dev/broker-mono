import { logger } from '@leyyo/core';
import {
  wireValueTool,
  type BrokerUnavailableError,
  type WireConsumerOptions,
} from '@leyyo/broker';
import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { kafkaCall } from './kafka-call.ctx.ts';
import { schemaIdFrame } from './schema-id-frame.ts';

/** What the reader drives of a consumer of the library. */
export type ReaderConsumer = Pick<KafkaJS.Consumer, 'pause' | 'resume' | 'seek' | 'commitOffsets'>;

/** A partition of a topic, as the library names it in a rebalance. */
export interface ReaderPartition {
  readonly topic: string;
  readonly partition: number;
}

/**
 * Messages a partition takes from the library before it is paused: enough to keep a handler busy
 * between two fetches, few enough to bound the memory of a partition that falls behind.
 */
const MAX_WAITING = 100;
/** A paused partition is resumed once this few messages wait. */
const RESUME_AT = MAX_WAITING / 2;

/** A partition's messages taken from the library, handled one after the other in their order. */
interface Line {
  readonly topic: string;
  readonly partition: number;
  /** The waiting messages; the first one is in hand while `running` is set. */
  readonly waiting: KafkaJS.KafkaMessage[];
  running: Promise<void> | undefined;
  isPaused: boolean;
  isRevoked: boolean;
  /** Aborted when the partition was lost: the lease of its messages (`WireMessage.leaseLost`). */
  readonly lost: AbortController;
  /** The offset given back last and its deliveries: only that offset can come again here. */
  givenBack: { readonly offset: string; readonly count: number } | undefined;
}

const log = logger.named('leyyo.broker.BrokerKafka');

/**
 * Hands the messages of a consumer to the base, each partition in its order, up to `concurrency`
 * partitions at once, and commits what was handled.
 *
 * The library fetches only while no message is in hand: with its own `eachMessage` held for the
 * whole handling, a message in hand (or its retries) on one partition held every other partition
 * once the few messages already fetched were done (broker-326). So `eachMessage` only queues the
 * message and returns at once; the library keeps fetching, and the reader runs the handlers. A
 * partition with `MAX_WAITING` messages waiting is paused, and resumed when they are half done.
 *
 * Offsets are committed by the reader (the library's `autoCommit` is off, since it would commit a
 * message as soon as it is queued): the next offset of every handled message, gathered while a
 * commit is under way. A message given back drops the messages queued behind it and seeks its
 * partition back to it, so it comes again first. A revoke waits for the messages in hand of the
 * revoked partitions and commits them before the partitions go; a stop does the same for all. Of
 * partitions already lost the handlers are stopped instead (`leaseLost`).
 */
export class PartitionReader {
  private readonly _lines = new Map<string, Line>();
  /** The offsets to commit next, per partition. */
  private readonly _done = new Map<string, { topic: string; partition: number; offset: string }>();
  private _committing: Promise<void> | undefined;
  private _running = 0;
  private readonly _slots: (() => void)[] = [];
  private _isStopping = false;

  constructor(
    private readonly _consumer: ReaderConsumer,
    private readonly _options: WireConsumerOptions,
    private readonly _concurrency: number,
    /** A header value as text (`headerTextOf` of the base). */
    private readonly _textOf: (value: unknown) => string | undefined,
    /** Reads values in the Confluent wire format (`shouldFrameSchemaId`). */
    private readonly _isFramed = false,
    /** Whether the broker has a payload check that reads bytes, asked at every framed message. */
    private readonly _canDecode: () => boolean = () => false,
  ) {}

  /** Queues a message the library read; called from the library's `eachMessage`. */
  take(topic: string, partition: number, message: KafkaJS.KafkaMessage): void {
    if (this._isStopping) {
      return;
    }
    const slot = `${topic}:${String(partition)}`;
    let line = this._lines.get(slot);
    if (line === undefined) {
      line = {
        topic,
        partition,
        waiting: [],
        running: undefined,
        isPaused: false,
        isRevoked: false,
        lost: new AbortController(),
        givenBack: undefined,
      };
      this._lines.set(slot, line);
    }
    line.waiting.push(message);
    if (line.waiting.length >= MAX_WAITING && !line.isPaused) {
      line.isPaused = true;
      this._consumer.pause([{ topic, partitions: [partition] }]);
    }
    line.running ??= this._run(slot, line);
  }

  /**
   * Waits for the messages in hand of revoked partitions, commits them and forgets them. With
   * `lost` the partitions are gone already (the group took this member for dead) and another
   * consumer may have their messages: the handlers in hand are stopped with it (fencing).
   */
  async revoke(
    partitions: readonly ReaderPartition[],
    lost?: BrokerUnavailableError,
  ): Promise<void> {
    const lines: Line[] = [];
    for (const { topic, partition } of partitions) {
      const slot = `${topic}:${String(partition)}`;
      const line = this._lines.get(slot);
      if (line !== undefined) {
        line.isRevoked = true;
        if (lost !== undefined) {
          line.lost.abort(lost);
        }
        lines.push(line);
        this._lines.delete(slot);
      }
    }
    await Promise.all(lines.map((l) => l.running ?? Promise.resolve()));
    for (const line of lines) {
      if (line.isPaused) {
        // The library keeps a pause of its own; a partition assigned again starts unpaused.
        this._consumer.resume([{ topic: line.topic, partitions: [line.partition] }]);
      }
    }
    await this._commit();
  }

  /** Stops taking messages, waits for those in hand and commits them. */
  async stop(): Promise<void> {
    this._isStopping = true;
    await Promise.all([...this._lines.values()].map((l) => l.running ?? Promise.resolve()));
    this._lines.clear();
    await this._commit();
  }

  /** Handles the messages of a partition one after the other until none waits. */
  private async _run(slot: string, line: Line): Promise<void> {
    // A function: a revoke or a stop comes while the loop waits, which the compiler does not see.
    const isLeaving = (): boolean => line.isRevoked || this._isStopping;
    try {
      while (line.waiting.length > 0 && !isLeaving()) {
        await this._acquire();
        let isHandled = false;
        const message = line.waiting[0];
        try {
          if (message === undefined || isLeaving()) {
            break;
          }
          isHandled = await this._handle(line, message);
        } finally {
          this._release();
        }
        if (isHandled) {
          line.waiting.shift();
          this._done.set(slot, {
            topic: line.topic,
            partition: line.partition,
            offset: (BigInt(message.offset) + 1n).toString(),
          });
          void this._commit();
          if (line.isPaused && line.waiting.length <= RESUME_AT && !isLeaving()) {
            line.isPaused = false;
            this._consumer.resume([{ topic: line.topic, partitions: [line.partition] }]);
          }
        } else {
          this._giveBack(line, message);
        }
      }
    } finally {
      line.running = undefined;
    }
  }

  /** Hands one message to the base; `false` when it was given back. */
  private async _handle(line: Line, message: KafkaJS.KafkaMessage): Promise<boolean> {
    const deliveryCount = line.givenBack?.offset === message.offset ? line.givenBack.count + 1 : 1;
    const headers: Record<string, string> = {};
    for (const [k, v] of Object.entries(message.headers ?? {})) {
      const text = this._textOf(v);
      if (text !== undefined) {
        headers[k] = text;
      }
    }
    const read = this._isFramed
      ? schemaIdFrame.read({ value: message.value, headers }, this._canDecode())
      : { value: message.value === null ? 'null' : wireValueTool.read(message.value), headers };
    try {
      await this._options.onMessage(line.topic, {
        ...(message.key === null ? {} : { key: message.key.toString() }),
        value: read.value,
        headers: read.headers,
        deliveryCount,
        leaseLost: line.lost.signal,
        writeCallFields: () => {
          kafkaCall.setAll({ partition: line.partition, offset: message.offset });
        },
      });
    } catch {
      // The base logged why (`log.5.3`).
      line.givenBack = { offset: message.offset, count: deliveryCount };
      return false;
    }
    line.givenBack = undefined;
    return true;
  }

  /**
   * A message given back comes again first: the messages queued behind it are dropped and the
   * partition is read again from it. A revoked or stopping partition is left to its next reader,
   * which begins at the committed offset.
   */
  private _giveBack(line: Line, message: KafkaJS.KafkaMessage): void {
    line.waiting.length = 0;
    if (line.isRevoked || this._isStopping) {
      return;
    }
    log.warn('a message is given back; it is read again from its offset', {
      group: this._options.group,
      topic: line.topic,
      partition: line.partition,
      offset: message.offset,
    });
    this._consumer.seek({ topic: line.topic, partition: line.partition, offset: message.offset });
    if (line.isPaused) {
      line.isPaused = false;
      this._consumer.resume([{ topic: line.topic, partitions: [line.partition] }]);
    }
  }

  /**
   * Commits the offsets of the handled messages; a call while a commit is under way waits for it,
   * and the offsets gathered meanwhile go in the next one. A failed commit is logged: the messages
   * come again to the next reader of the partition.
   */
  private _commit(): Promise<void> {
    this._committing ??= (async () => {
      try {
        // At least one turn, so `_committing` is set before it is cleared.
        await Promise.resolve();
        while (this._done.size > 0) {
          const offsets = [...this._done.values()];
          this._done.clear();
          try {
            await this._consumer.commitOffsets(offsets);
          } catch (e) {
            log.warn(
              'the offsets of a consumer could not be committed; its messages may come again',
              e,
              {
                group: this._options.group,
                offsets,
              },
            );
          }
        }
      } finally {
        this._committing = undefined;
      }
    })();
    return this._committing;
  }

  /** Waits for one of the `concurrency` slots. */
  private _acquire(): Promise<void> {
    if (this._running < this._concurrency) {
      this._running++;
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this._slots.push(resolve);
    });
  }

  /** Gives a slot to the next partition waiting for one. */
  private _release(): void {
    const next = this._slots.shift();
    if (next === undefined) {
      this._running--;
    } else {
      next();
    }
  }
}
