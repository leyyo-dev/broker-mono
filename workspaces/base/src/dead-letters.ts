import { correlation, DeveloperError } from '@leyyo/core';
import type { WireMessage } from './base.ts';
import { BrokerDeadLetterAmbiguousError } from './errors/broker-dead-letter-ambiguous.error.ts';
import { BrokerDeadLetterNotFoundError } from './errors/broker-dead-letter-not-found.error.ts';

/** The most letters one page of a list holds; the default of its `limit` too. */
const MAX_PAGE = 100;
/** The most letters an ambiguous id names in its error. */
const MAX_NAMED = 10;

/** A dead letter as the driver keeps it. */
export interface WireDeadLetter {
  /** Where the driver keeps it, for `remove`: a sequence of its stream. */
  readonly position: string;
  readonly message: WireMessage;
  /** When the broker stored it, ISO 8601, where it tells. */
  readonly storedAt?: string;
}

/** A page of the dead letters of a driver. */
export interface WireDeadLetterPage {
  readonly letters: readonly WireDeadLetter[];
  /** Where the next page starts; missing after the last one. */
  readonly next?: string;
}

/**
 * How a driver reads single dead letters. Only a driver whose broker shows a message without
 * taking it has one: a queue that hides what it shows, or counts each look as a delivery (SQS,
 * Pub/Sub, RabbitMQ), would lose or delay letters by listing them.
 */
export interface WireDeadLetters {
  /**
   * The letters of a `.dlq` topic from `cursor` on, oldest first, without consuming or hiding one.
   * `group` is the group of `replay`: what it moved already is left out. Empty without the topic.
   */
  read(
    topic: string,
    group: string,
    cursor: string | undefined,
    limit: number,
  ): Promise<WireDeadLetterPage>;
  /**
   * Removes one letter and leaves the others; answers whether it was there. Left out by a driver
   * whose broker keeps a log nothing can be taken out of.
   */
  remove?(topic: string, position: string): Promise<boolean>;
}

/** What the driver of a broker can do with single dead letters (`deadLetterSupport`). */
export interface DeadLetterSupport {
  /** `listDeadLetters`. */
  readonly canList: boolean;
  /** `discardDeadLetter`, and `replay` with an `id`. */
  readonly canSelect: boolean;
}

/** Which dead letter: by the letter's own id, or by the id of its event. */
export interface DeadLetterSelection {
  /** `DeadLetter.id`, or the `event-id` of the message when one letter fits it. */
  readonly id: string;
  /** The consumer group it failed in: tells the letters of one event apart. */
  readonly group?: string;
}

/** Options of `listDeadLetters`. */
export interface DeadLetterListOptions {
  /** At most this many letters are read for the page, 1 to 100; 100 by default. */
  readonly limit?: number;
  /** `cursor` of the page before. */
  readonly cursor?: string;
  /** Only the letters of this consumer group; a page may then hold fewer than `limit`. */
  readonly group?: string;
}

/**
 * What is told about a dead letter. Never its data, its key or its headers: they may hold personal
 * data, and who may see the letters of a topic may not be who may read its messages.
 */
export interface DeadLetter {
  /** Its own id; missing for one Leyyo did not write, which cannot be selected. */
  readonly id?: string;
  /** The topic it failed on. */
  readonly topic: string;
  /** The consumer group it failed in. */
  readonly group?: string;
  /** The name of the error of its last try. */
  readonly error?: string;
  /** How many times it was tried. */
  readonly attempts?: number;
  /** The id of its event (`event-id`). */
  readonly eventId?: string;
  readonly correlationId?: string;
  readonly sizeBytes: number;
  /**
   * When the broker stored it, ISO 8601, where it tells.
   * @see ISO 8601
   */
  readonly storedAt?: string;
}

/** A page of dead letters. */
export interface DeadLetterPage {
  readonly items: readonly DeadLetter[];
  /** For the next page; missing after the last one. */
  readonly cursor?: string;
}

/** Where a selection looks. */
export interface DeadLetterPlace {
  readonly connection: string;
  readonly driver: string;
  readonly topic: string;
}

/**
 * Finds single dead letters through the driver (`WireDeadLetters`).
 * @internal
 */
export interface DeadLetterPicker {
  /** The most letters of a page. */
  readonly maxPage: number;
  /** What is told about a letter. */
  describe(topic: string, letter: WireDeadLetter): DeadLetter;
  /**
   * The one letter a selection fits. Reads every letter: an id that fits two is never answered
   * with the first.
   * @throws {BrokerDeadLetterNotFoundError} When none fits.
   * @throws {BrokerDeadLetterAmbiguousError} When several fit.
   */
  pick(
    place: DeadLetterPlace,
    selection: DeadLetterSelection,
    read: (cursor: string | undefined) => Promise<WireDeadLetterPage>,
  ): Promise<WireDeadLetter>;
  /** The error of a driver that cannot do it. */
  unsupported(place: DeadLetterPlace, operation: 'list' | 'select'): DeveloperError;
}

class DeadLetterPickerImpl implements DeadLetterPicker {
  readonly maxPage = MAX_PAGE;

  describe(topic: string, letter: WireDeadLetter): DeadLetter {
    const { headers, value } = letter.message;
    const attempts = Number(headers['dlq-attempts']);
    const texts = {
      id: headers['dlq-id'],
      group: headers['dlq-group'],
      error: headers['dlq-error'],
      eventId: headers['event-id'],
      correlationId: headers[correlation.eventHeader],
      storedAt: letter.storedAt,
    };
    return {
      topic,
      sizeBytes: typeof value === 'string' ? Buffer.byteLength(value) : value.byteLength,
      ...Object.fromEntries(Object.entries(texts).filter(([, v]) => v !== undefined && v !== '')),
      ...(Number.isSafeInteger(attempts) && attempts > 0 ? { attempts } : {}),
    };
  }

  async pick(
    place: DeadLetterPlace,
    selection: DeadLetterSelection,
    read: (cursor: string | undefined) => Promise<WireDeadLetterPage>,
  ): Promise<WireDeadLetter> {
    const byEvent: WireDeadLetter[] = [];
    let count = 0;
    let cursor: string | undefined;
    do {
      const page = await read(cursor);
      for (const letter of page.letters) {
        const { headers } = letter.message;
        const id = headers['dlq-id'];
        const group = headers['dlq-group'];
        if (
          id === undefined ||
          group === undefined ||
          (selection.group !== undefined && selection.group !== group)
        ) {
          continue;
        }
        if (id === selection.id) {
          // Its own id is random: no other letter has it.
          return letter;
        }
        if (headers['event-id'] === selection.id) {
          count++;
          if (byEvent.length < MAX_NAMED) {
            byEvent.push(letter);
          }
        }
      }
      cursor = page.next;
    } while (cursor !== undefined);
    const [found] = byEvent;
    if (found === undefined) {
      throw new BrokerDeadLetterNotFoundError({ ...place, ...selection });
    }
    if (count > 1) {
      throw new BrokerDeadLetterAmbiguousError({
        ...place,
        ...selection,
        count,
        letters: byEvent.map(
          (l) => `${l.message.headers['dlq-id'] ?? ''} of ${l.message.headers['dlq-group'] ?? ''}`,
        ),
      });
    }
    return found;
  }

  unsupported(place: DeadLetterPlace, operation: 'list' | 'select'): DeveloperError {
    return new DeveloperError(
      'leyyo.broker.dead-letters-unsupported',
      `The ${place.driver} driver cannot ${operation} single dead letters`,
      {
        ...place,
        operation,
        hint: 'Its broker cannot show a message without taking it, or cannot take one out from between the others, so nothing was read. broker.deadLetterSupport tells what a driver can do.',
        fix: `Replay the letters of the topic together, oldest first, with a limit: leyyo run broker.replay ${place.topic} --limit 100.`,
      },
    );
  }
}

/**
 * Finds single dead letters.
 * @internal
 */
export const deadLetterPicker: DeadLetterPicker = new DeadLetterPickerImpl();
