import { randomUUID } from 'node:crypto';
import { logger } from '@leyyo/core';
import {
  BROKER_KEY_HEADER,
  wireValueTool,
  type WireDeadLetter,
  type WireDeadLetterPage,
} from '@leyyo/broker';
import type { KafkaJS } from '@confluentinc/kafka-javascript';

/** librdkafka's code of a rebalance that assigns partitions (`ERR__ASSIGN_PARTITIONS`). */
const ASSIGN_PARTITIONS = -175;
/**
 * A partition that gives nothing for this long is at its end: the last offsets of a log may hold
 * no message (compacted ones, the markers of a transaction).
 */
const QUIET_MS = 2000;

const log = logger.named('leyyo.broker.BrokerKafka');

/** What a page is read from. */
interface LetterSource {
  readonly kafka: KafkaJS.Kafka;
  readonly admin: Pick<KafkaJS.Admin, 'deleteGroups'>;
  readonly topic: string;
  /** The group of `replay`, whose name the reader's own begins with. */
  readonly group: string;
  readonly limit: number;
  /** The offsets to read per partition: from `from`, up to `end` (not included). */
  readonly spans: ReadonlyMap<number, { readonly from: number; readonly end: number }>;
  readonly headerTextOf: (value: unknown) => string | undefined;
}

/**
 * Reads a page of a `.dlq` topic without touching the group of the replay: with a consumer in a
 * group of its own, placed at the offsets asked for and never committing; the group is deleted
 * at the end.
 */
interface LetterReader {
  /** The letters of the spans, at most `limit`; within a page the oldest first. */
  read(source: LetterSource): Promise<WireDeadLetterPage>;
  /** The offsets of a cursor, by partition. */
  parse(cursor: string): ReadonlyMap<number, number>;
}

class LetterReaderImpl implements LetterReader {
  async read(source: LetterSource): Promise<WireDeadLetterPage> {
    const { topic, limit, spans } = source;
    // Where each partition goes on; at its end it is done.
    const next = new Map([...spans].map(([partition, s]) => [partition, s.from]));
    const isDone = (): boolean =>
      [...spans].every(([partition, s]) => (next.get(partition) ?? 0) >= s.end);
    if (isDone()) {
      return { letters: [] };
    }
    const letters: WireDeadLetter[] = [];
    const over = Promise.withResolvers<undefined>();
    let quiet: ReturnType<typeof setTimeout> | undefined;
    const wait = (): void => {
      clearTimeout(quiet);
      quiet = setTimeout(() => {
        for (const [partition, s] of spans) {
          next.set(partition, s.end);
        }
        over.resolve(undefined);
      }, QUIET_MS);
    };
    const groupId = `${source.group}.list-${randomUUID()}`;
    const consumer = source.kafka.consumer({
      kafkaJS: {
        groupId,
        fromBeginning: true,
        autoCommit: false,
      },
      rebalance_cb: (
        err: { readonly code?: unknown } | undefined,
        assignment: readonly { readonly topic: string; readonly partition: number }[] | undefined,
      ) => {
        if (err?.code !== ASSIGN_PARTITIONS) {
          return undefined;
        }
        wait();
        return (assignment ?? []).map((a) => ({
          topic: a.topic,
          partition: a.partition,
          offset: next.get(a.partition) ?? 0,
        }));
      },
    });
    await consumer.connect();
    try {
      await consumer.subscribe({ topics: [topic] });
      await consumer.run({
        partitionsConsumedConcurrently: 1,
        eachMessage: ({ partition, message }) => {
          const offset = Number(message.offset);
          const span = spans.get(partition);
          if (
            letters.length < limit &&
            span !== undefined &&
            offset < span.end &&
            // A rebalance may read an offset again.
            offset >= (next.get(partition) ?? 0)
          ) {
            wait();
            letters.push(this._letterOf(partition, message, source.headerTextOf));
            next.set(partition, offset + 1);
          }
          if (letters.length >= limit || isDone()) {
            over.resolve(undefined);
          }
          return Promise.resolve();
        },
      });
      await over.promise;
    } finally {
      clearTimeout(quiet);
      await consumer.disconnect().catch((e: unknown) => {
        log.warn('the reader of a list of dead letters did not close', e, { topic });
      });
      // Empty and without offsets; the cluster would forget it by itself, only much later.
      await source.admin.deleteGroups([groupId]).catch((e: unknown) => {
        log.debug('the group of a list of dead letters stays until the cluster drops it', {
          topic,
          reason: e instanceof Error ? e.message : String(e),
        });
      });
    }
    letters.sort((a, b) => (a.storedAt ?? '').localeCompare(b.storedAt ?? ''));
    return {
      letters,
      ...(isDone() ? {} : { next: [...next].map((i) => i.join(':')).join(',') }),
    };
  }

  parse(cursor: string): ReadonlyMap<number, number> {
    return new Map(
      cursor.split(',').map((part) => {
        const [partition, offset] = part.split(':', 2);
        return [Number(partition), Number(offset)];
      }),
    );
  }

  private _letterOf(
    partition: number,
    message: KafkaJS.KafkaMessage,
    headerTextOf: LetterSource['headerTextOf'],
  ): WireDeadLetter {
    const headers: Record<string, string> = {};
    for (const [name, value] of Object.entries(message.headers ?? {})) {
      const text = headerTextOf(value);
      if (text !== undefined && name !== BROKER_KEY_HEADER) {
        headers[name] = text;
      }
    }
    return {
      position: `${String(partition)}:${message.offset}`,
      message: { value: wireValueTool.read(message.value ?? Buffer.alloc(0)), headers },
      storedAt: new Date(Number(message.timestamp)).toISOString(),
    };
  }
}

/** Reads pages of dead letters. */
export const letterReader: LetterReader = new LetterReaderImpl();
