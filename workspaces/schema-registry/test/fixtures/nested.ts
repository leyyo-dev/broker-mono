// DTOs with nested classes, for the schemas that must not depend on the names of their classes.
import { defineNamespace, Field, Fqn } from '@leyyo/core';

const FQN = defineNamespace('sample.broker.schema');

/** A line of an order. */
@Fqn(FQN)
export class OrderLine {
  @Field('leyyo.core.PlainText')
  sku!: string;

  @Field('leyyo.core.Integer')
  quantity!: number;
}

/** `OrderLine` under another name. */
@Fqn(FQN)
export class OrderRow {
  @Field('leyyo.core.PlainText')
  sku!: string;

  @Field('leyyo.core.Integer')
  quantity!: number;
}

/** `OrderLine` after a breaking change: the quantity is a text. */
@Fqn(FQN)
export class OrderLineChanged {
  @Field('leyyo.core.PlainText')
  sku!: string;

  @Field('leyyo.core.PlainText')
  quantity!: string;
}

/** An order with a nested class, used twice. */
export class OrderPlaced {
  @Field('leyyo.core.PlainText')
  orderId!: string;

  @Field(OrderLine)
  first!: OrderLine;

  @Field('List<sample.broker.schema.OrderLine>')
  lines!: OrderLine[];
}

/** `OrderPlaced` with its nested class renamed. */
export class OrderPlacedRenamed {
  @Field('leyyo.core.PlainText')
  orderId!: string;

  @Field(OrderRow)
  first!: OrderRow;

  @Field('List<sample.broker.schema.OrderRow>')
  lines!: OrderRow[];
}

/** `OrderPlaced` with its nested class changed. */
export class OrderPlacedChanged {
  @Field('leyyo.core.PlainText')
  orderId!: string;

  @Field(OrderLineChanged)
  first!: OrderLineChanged;

  @Field('List<sample.broker.schema.OrderLineChanged>')
  lines!: OrderLineChanged[];
}

/** A class that holds itself. */
@Fqn(FQN)
export class Category {
  @Field('leyyo.core.PlainText')
  name!: string;

  @Field('List<sample.broker.schema.Category>')
  children!: Category[];
}

/** `Category` under another name. */
@Fqn(FQN)
export class Group {
  @Field('leyyo.core.PlainText')
  name!: string;

  @Field('List<sample.broker.schema.Group>')
  children!: Group[];
}

/** An event whose payload holds a class that holds itself. */
export class CatalogChanged {
  @Field(Category)
  root!: Category;
}

/** `CatalogChanged` with its nested class renamed. */
export class CatalogChangedRenamed {
  @Field(Group)
  root!: Group;
}
