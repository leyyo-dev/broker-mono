/** What a payload is made of, apart from any schema language: what `PayloadShaper` reads from a DTO. */
export type PayloadShape =
  | { readonly kind: 'text' | 'integer' | 'number' | 'boolean' }
  | { readonly kind: 'list'; readonly items: ShapeSlot }
  | { readonly kind: 'map'; readonly values: ShapeSlot }
  | RecordShape;

/** A place of a value: its shape and whether it may be `null`. */
export interface ShapeSlot {
  readonly shape: PayloadShape;
  readonly isNullable: boolean;
  /** Where it is in the payload, for errors: `lines[].sku`. */
  readonly path: string;
}

/** A DTO: its fields in their order, under a name made of its place, never of its class. */
export interface RecordShape {
  readonly kind: 'record';
  readonly name: string;
  readonly fields: ShapeField[];
}

/** A field of a DTO. */
export interface ShapeField extends ShapeSlot {
  readonly name: string;
  /** The field may be missing. */
  readonly isOptional: boolean;
}
