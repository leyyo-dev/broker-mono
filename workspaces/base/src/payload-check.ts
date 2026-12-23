import { DeveloperError, type TypeInput } from '@leyyo/core';

/** An event a `@Publish` method of a `@Producer` declares: its topic, version and DTO. */
export interface BrokerPublishedEvent {
  /** The name of the broker the producer publishes to. */
  readonly broker: string;
  /** The topic, by its name. */
  readonly topic: string;
  /** The version of the payload's shape; 1 without one. */
  readonly dataVersion: number;
  /**
   * The type of the payload: the type of `@Input`, else the recorded input of the method
   * (`types.json`); `undefined` when the method has neither, so nothing describes its payload.
   */
  readonly type: TypeInput | undefined;
  /** Where it is declared: `OrderProducer.created`. */
  readonly source: string;
}

/** What a payload check is told of a message: its data, its version and, received, its headers. */
export interface BrokerCheckedPayload {
  readonly data: unknown;
  readonly dataVersion: number;
  /** The headers of a received message; empty for one being published. */
  readonly headers: Readonly<Record<string, string>>;
  /**
   * For a message being published by a `@Publish` method: the type the method checked `data`
   * against (`@Input`, else its recorded input), the `type` of its `BrokerPublishedEvent`. The
   * check and the writing of the message happen in one turn of this process, so what is sent is
   * what was checked; a check of the same type may skip its own. Only the broker sets it, from a
   * record no caller reaches: it is absent for `publish` and `publishMany` called with any
   * object, for a publish relayed from an isolated worker, and for a received message.
   */
  readonly checkedType?: TypeInput;
}

/**
 * A check of the payloads of one broker against something outside the service, such as a schema
 * registry (broker-11, `@leyyo/broker-schema-registry`): told of the events at start, asked
 * before every message is written and before every try of a received one.
 */
export interface BrokerPayloadCheck {
  /**
   * Called once at bootstrap by `BrokerHost`, after the producers are declared, with the events of
   * the `@Publish` methods of this broker; never in a task (`leyyo run`). A rejection ends the
   * start.
   */
  prepare?(events: readonly BrokerPublishedEvent[]): Promise<void>;
  /**
   * Called before a message of `topic` is written; the headers it answers are added to the
   * message (they win over the caller's own of the same name, never over the broker's). A
   * rejection fails the publish, and nothing of the call is sent.
   */
  outgoing(topic: string, payload: BrokerCheckedPayload): Promise<Readonly<Record<string, string>>>;
  /**
   * Called before every try of a received message, in the context of the try; never for a dead
   * letter. A rejection with a `ServiceUnavailableError` of `@leyyo/core` is a failed try, tried
   * again like a failing handler; any other one sends the message to the dead letters without a
   * further try, since the same payload fails the same check again.
   */
  incoming(topic: string, payload: BrokerCheckedPayload): Promise<void>;
}

/**
 * The payload checks a service attached to its brokers, by the name of the broker (broker-11). A
 * broker asks for the check of its name at every publish and delivery, so a check is attached at
 * start, before the first message.
 */
export interface BrokerPayloadChecks {
  /**
   * Attaches the check of the broker `name`. Only the application attaches (or the setup of a
   * package on its behalf).
   * @throws {DeveloperError} `leyyo.broker.payload-check-taken` for a broker that has one.
   */
  attach(name: string, check: BrokerPayloadCheck): BrokerPayloadCheck;
  /** The check attached to the broker `name`, else `undefined`. */
  find(name: string): BrokerPayloadCheck | undefined;
  /** The names of the brokers with an attached check. */
  names(): readonly string[];
  /** Forgets every attached check. Only for tests. */
  $testReset(): void;
}

class BrokerPayloadChecksImpl implements BrokerPayloadChecks {
  private readonly _checks = new Map<string, BrokerPayloadCheck>();

  attach(name: string, check: BrokerPayloadCheck): BrokerPayloadCheck {
    if (this._checks.has(name)) {
      throw new DeveloperError(
        'leyyo.broker.payload-check-taken',
        `The broker ${name} has a payload check attached already`,
        {
          connection: name,
          hint: 'A broker asks one check about its payloads; a second one would write its headers over the first and judge a message twice.',
          fix: `Attach one check to the broker ${name}, at start; for another broker pass its name: brokerPayloadChecks.attach('<broker>', check).`,
        },
      );
    }
    this._checks.set(name, check);
    return check;
  }

  find(name: string): BrokerPayloadCheck | undefined {
    return this._checks.get(name);
  }

  names(): readonly string[] {
    return [...this._checks.keys()];
  }

  $testReset(): void {
    this._checks.clear();
  }
}

/** The payload checks attached to the brokers of the process. */
export const brokerPayloadChecks: BrokerPayloadChecks = new BrokerPayloadChecksImpl();
