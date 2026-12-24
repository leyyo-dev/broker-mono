/** The variable-length integers of Protobuf, as far as the wire formats use them. */
export interface Varint {
  /** The bytes of a whole number of at most 32 bits. */
  write(value: number): Uint8Array;
  /** The number at `from` and where it ends; `undefined` when it is cut off or too long. */
  read(
    bytes: Uint8Array,
    from: number,
  ): { readonly value: number; readonly end: number } | undefined;
}

/** The most bytes a number of 32 bits takes. */
const MAX_BYTES = 5;

class VarintImpl implements Varint {
  write(value: number): Uint8Array {
    const out: number[] = [];
    let rest = value;
    while (rest > 0x7f) {
      out.push((rest % 0x80) | 0x80);
      rest = Math.floor(rest / 0x80);
    }
    out.push(rest);
    return Uint8Array.from(out);
  }

  read(
    bytes: Uint8Array,
    from: number,
  ): { readonly value: number; readonly end: number } | undefined {
    let value = 0;
    for (let index = 0; index < MAX_BYTES; index++) {
      const byte = bytes[from + index];
      if (byte === undefined) {
        return undefined;
      }
      value += (byte & 0x7f) * 2 ** (7 * index);
      if (byte < 0x80) {
        return { value, end: from + index + 1 };
      }
    }
    return undefined;
  }
}

/** The variable-length integers of Protobuf. */
export const varint: Varint = new VarintImpl();
