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

/** The payload of a message in a binary format, as a payload check wrote it. */
export interface BrokerEncodedPayload {
  /**
   * The bytes to send, with whatever the format puts in front of them (the wire format of a schema
   * registry). They begin with a control character no JSON text begins with, which is how a
   * consumer tells them from JSON (`wireValueTool`).
   */
  readonly value: Uint8Array;
  /** The media type of the bytes, the `content-type` header of the message. */
  readonly contentType: string;
}

/** What a payload check may ask of its broker at start. */
export interface BrokerPayloadCarrier {
  /**
   * Checks that the broker can carry the binary values of a topic; called at start for every
   * event the check will write in a binary format, as the broker calls it before each publish.
   * @throws {DeveloperError} `leyyo.broker.unsupported-bytes` for a driver whose library carries
   * text only (`canCarryBytes`), `leyyo.broker.structured-bytes` with CloudEvents in structured
   * mode.
   */
  checkBytes(topic: string): void;
}

/** The binary formats of a payload check: which events are written so, and both ways. */
export interface BrokerPayloadBinary {
  /**
   * Whether the messages of a topic and data version are written in a binary format instead of
   * JSON. Asked at every publish, so it reads state only.
   */
  has(topic: string, dataVersion: number): boolean;
  /**
   * Writes the payload of a message of such an event, after `outgoing` took it. `json` is the JSON
   * text of the data, written in the turn of the publish, so what is encoded is what was given, in
   * the form a JSON message would have. A rejection fails the publish, and nothing of the call is
   * sent.
   */
  encode(
    topic: string,
    payload: { readonly json: string; readonly dataVersion: number },
  ): Promise<BrokerEncodedPayload>;
  /**
   * Reads a received binary value into the data the handler gets, before every try, in the place
   * of `incoming`; the same rules hold for its rejections. A dead letter is read too (`topic` ends
   * with `.dlq` then), since nobody could read it otherwise.
   */
  decode(
    topic: string,
    payload: Omit<BrokerCheckedPayload, 'data'> & { readonly value: Uint8Array },
  ): Promise<unknown>;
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
   * start. `carrier` is the broker, asked for the events written in a binary format.
   */
  prepare?(events: readonly BrokerPublishedEvent[], carrier?: BrokerPayloadCarrier): Promise<void>;
  /**
   * Called before a message of `topic` is written; the headers it answers are added to the
   * message (they win over the caller's own of the same name, never over the broker's). A
   * rejection fails the publish, and nothing of the call is sent.
   */
  outgoing(topic: string, payload: BrokerCheckedPayload): Promise<Readonly<Record<string, string>>>;
  /**
   * Called before every try of a received message, in the context of the try; never for a dead
   * letter. A rejection with a `ServiceUnavailableError` of `@leyyo/core` is a failed try, tried
   * again like a failing handler; one `isSetupFailure` names holds the message back; any other one
   * sends the message to the dead letters without a further try, since the same payload fails the
   * same check again.
   */
  incoming(topic: string, payload: BrokerCheckedPayload): Promise<void>;
  /**
   * Whether a rejection of `incoming` or `binary.decode` says nothing about the message: the
   * service cannot ask (refused credentials, a missing library, a registry that is down). Such a
   * message is never a dead letter; it waits until the check can ask again.
   */
  isSetupFailure?(error: unknown): boolean;
  /**
   * The binary formats the check writes and reads (Avro, Protobuf); a check without it knows JSON
   * only, and a received binary value then goes to the dead letters with `BrokerValueBinaryError`.
   */
  readonly binary?: BrokerPayloadBinary;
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
