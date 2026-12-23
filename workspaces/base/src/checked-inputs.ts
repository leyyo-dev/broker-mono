import type { TypeInput } from '@leyyo/core';

/**
 * The publish inputs a `@Publish` method of this process built from data it had just checked
 * against a type (broker-11). Kept by the identity of the input object, which only the method and
 * the broker ever hold, so a caller of `publish` cannot claim a check: a plain object it passes is
 * not in here, and nothing of the package's API adds one.
 * @internal
 */
export interface CheckedInputs {
  /** Remembers that the data of `input` was checked against `type`; the input is frozen. */
  mark<T extends object>(input: T, type: TypeInput): T;
  /** The type the data of `input` was checked against; `undefined` for any other object. */
  typeOf(input: object): TypeInput | undefined;
}

class CheckedInputsImpl implements CheckedInputs {
  private readonly _types = new WeakMap<object, TypeInput>();

  mark<T extends object>(input: T, type: TypeInput): T {
    this._types.set(input, type);
    // The data of a marked input cannot be exchanged for another object afterwards.
    return Object.freeze(input);
  }

  typeOf(input: object): TypeInput | undefined {
    return this._types.get(input);
  }
}

/** The checked publish inputs of the process; never exported from the package. */
export const checkedInputs: CheckedInputs = new CheckedInputsImpl();
