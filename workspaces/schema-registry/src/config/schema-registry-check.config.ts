import { Field } from '@leyyo/core';
import type { SchemaCompatibility } from '../schema-compatibility.ts';
import type { SchemaFormat } from '../schema-format.ts';

/** How a broker uses its schema registry, whichever registry it is. */
export interface SchemaRegistryCheckOptions {
  /**
   * Registers the schema of every event at start (and at the first publish of one the start could
   * not register); on when missing. Off, the service only looks the id of its schema up, so a
   * pipeline registers (`leyyo run broker.schema-check --register`) and the service needs no
   * write grant; a schema the registry lacks then ends the start.
   */
  readonly shouldRegister?: boolean | undefined;
  /**
   * Checks every received message against the schema its `Schema-Id` header names, before its
   * handler, and refuses an id whose schema is not held by the subject of the message's topic
   * and data version (`BrokerSchemaForeignError`); off when missing (the handler's own `@Input` checks the payload against the
   * consumer's DTO either way).
   */
  readonly shouldValidate?: boolean | undefined;
  /**
   * Checks every payload of a declared event against the schema of that event before it is sent
   * (no call of the registry); on when missing. A payload that does not fit fails the publish
   * with the `ValidationError` of `@leyyo/core` and nothing is sent. A `@Publish` method with
   * `@Input` checked its payload already; `broker.publish(...)` of an event declared with
   * `.event(...)` has no other check.
   */
  readonly shouldValidateOutgoing?: boolean | undefined;
  /**
   * Refuses what the registry does not cover: a publish to a topic without a declared event (a
   * developer error) and, with `shouldValidate`, a received message without `Schema-Id`
   * (`BrokerSchemaIdInvalidError`, to the dead letters); off when missing, so such messages pass.
   */
  readonly isRequired?: boolean | undefined;
  /**
   * How the payloads are written: `json` when missing, or `avro` or `protobuf`, whose schemas are
   * made from the same DTOs and whose messages carry the id of the schema in front of the payload.
   */
  readonly format?: SchemaFormat | undefined;
  /**
   * The compatibility set on the subject of every event at start, before its schema is
   * registered; the registry's own setting stays when missing.
   */
  readonly compatibility?: SchemaCompatibility | undefined;
  /** The most schemas kept by id for the consumers; 1000 when missing, the oldest forgotten first. */
  readonly maxSchemas?: number | undefined;
  /**
   * The subject of an event; given in code only. Without it `<topic>-value` for the data version
   * 1 (the `TopicNameStrategy` of Confluent's serializers) and `<topic>.v<n>-value` for a later
   * one: a new data version is a breaking change, which the subject of the first would refuse.
   */
  readonly subjectOf?: ((topic: string, dataVersion: number) => string) | undefined;
  /**
   * The format of one event, for a service that writes some of them in another one; given in code
   * only. `undefined` leaves the event to `format`.
   */
  readonly formatOf?:
    ((topic: string, dataVersion: number) => SchemaFormat | undefined) | undefined;
  /**
   * The Protobuf number of a field, by its path in the payload (`lines[].sku`); given in code
   * only. `undefined` leaves it to the number made of the field's name. For a schema that exists
   * already, or a field that was renamed and keeps its number.
   */
  readonly fieldNumberOf?: ((topic: string, path: string) => number | undefined) | undefined;
}

/** The fields every config of a schema registry has. */
export abstract class SchemaRegistryCheckConfig {
  /** `<PREFIX>_SHOULD_REGISTER`: registers the schemas at start; on when missing. */
  @Field('boolean | undefined')
  shouldRegister: boolean | undefined;
  /** `<PREFIX>_SHOULD_VALIDATE`: checks received messages; off when missing. */
  @Field('boolean | undefined')
  shouldValidate: boolean | undefined;
  /** `<PREFIX>_SHOULD_VALIDATE_OUTGOING`: checks payloads before they are sent; on when missing. */
  @Field('boolean | undefined')
  shouldValidateOutgoing: boolean | undefined;
  /** `<PREFIX>_IS_REQUIRED`: refuses what the registry does not cover; off when missing. */
  @Field('boolean | undefined')
  isRequired: boolean | undefined;
  /** `<PREFIX>_FORMAT`: `json` (when missing), `avro` or `protobuf`. */
  @Field('leyyo.broker.schema.SchemaFormat | undefined')
  format: SchemaFormat | undefined;
  /** `<PREFIX>_COMPATIBILITY`: the compatibility set on every subject at start. */
  @Field('leyyo.broker.schema.SchemaCompatibility | undefined')
  compatibility: SchemaCompatibility | undefined;
  /** `<PREFIX>_MAX_SCHEMAS`: the most schemas kept by id; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxSchemas: number | undefined;
}
