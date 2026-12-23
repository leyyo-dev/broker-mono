import { Field } from '@leyyo/core';

/** The payload of the bench: about 190 bytes of JSON. */
export class BikeRented {
  @Field('leyyo.core.PlainText')
  rentalId!: string;

  @Field('leyyo.core.PlainText')
  bikeId!: string;

  @Field('leyyo.core.PlainText')
  riderId!: string;

  @Field('leyyo.core.PlainText')
  station!: string;

  @Field('leyyo.core.PlainText')
  plan!: string;

  @Field('leyyo.core.Integer')
  minutes!: number;

  @Field('leyyo.core.Integer')
  priceCents!: number;

  @Field('leyyo.core.PlainText')
  startedAt!: string;
}
