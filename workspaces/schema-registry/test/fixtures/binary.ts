// The payloads of the tests of the binary formats.
import { defineNamespace, Field, Fqn } from '@leyyo/core';

const FQN = defineNamespace('sample.broker.schema');

@Fqn(FQN)
export class Place {
  @Field('leyyo.core.PlainText')
  city!: string;

  @Field('leyyo.core.PlainText | undefined')
  zip_code: string | undefined;
}

/** Every shape both Avro and Protobuf say. */
export class ParcelSent {
  @Field('leyyo.core.PlainText')
  parcelId!: string;

  @Field('leyyo.core.Integer')
  grams!: number;

  @Field('number')
  price!: number;

  @Field('boolean')
  isFragile!: boolean;

  @Field('leyyo.core.PlainText')
  sentAt!: string;

  @Field('leyyo.core.PlainText | undefined')
  note: string | undefined;

  @Field(Place)
  from!: Place;

  @Field('List<sample.broker.schema.Place>')
  stops!: Place[];

  @Field('Record<string, leyyo.core.Integer>')
  counts!: Record<string, number>;
}

/** What only Avro says: `null`, and lists that may be missing. */
export class ParcelHeld {
  @Field('leyyo.core.PlainText | null')
  reason!: string | null;

  @Field('leyyo.core.PlainText[] | undefined')
  tags: string[] | undefined;

  @Field('leyyo.core.PlainText | undefined')
  note: string | undefined;
}

/** A field without a type, two levels down. */
@Fqn(FQN)
export class LooseLine {
  @Field('unknown')
  extra!: unknown;
}
export class LooseSent {
  @Field('List<sample.broker.schema.LooseLine>')
  lines!: LooseLine[];
}

export class UnionSent {
  @Field('leyyo.core.PlainText | leyyo.core.Integer')
  value!: string | number;
}

export class BothSent {
  @Field('leyyo.core.PlainText | null | undefined')
  value!: string | null | undefined;
}

/** `ParcelSent` with a field more that may be missing. */
export class ParcelSentMore extends ParcelSent {
  @Field('leyyo.core.PlainText | undefined')
  carrier: string | undefined;
}

/** `ParcelSent` after a breaking change: the weight is a text. */
export class ParcelSentChanged {
  @Field('leyyo.core.PlainText')
  parcelId!: string;

  @Field('leyyo.core.PlainText')
  grams!: string;
}
