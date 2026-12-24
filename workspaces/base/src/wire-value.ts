/** The first byte a JSON text may have below the space: a tab, a line feed, a carriage return. */
const TEXT_CONTROLS: ReadonlySet<number> = new Set([0x09, 0x0a, 0x0d]);
/** The space: every other first byte of a JSON text is at or above it. */
const SPACE = 0x20;

/**
 * The value of a message between a driver and its library, which carries bytes (broker-11): JSON
 * stays the text it is, a value in a binary format (Avro, Protobuf, in the wire format of a schema
 * registry) stays bytes. For the drivers and the hosts of platforms.
 */
export interface WireValueTool {
  /**
   * The value of a received body: bytes when it begins with a control character no JSON text
   * begins with (the magic byte 0 of Confluent's wire format, the header version 3 of AWS Glue's),
   * else its text. So a body that is JSON is always a text, whoever sent it, and one that is not
   * reaches a payload check, or the dead letters, byte by byte as it came.
   */
  read(body: Uint8Array): string | Uint8Array;
  /** The body to send of a value: the UTF-8 of a text, bytes as they are (never a copy). */
  write(value: string | Uint8Array): Buffer;
}

class WireValueToolImpl implements WireValueTool {
  read(body: Uint8Array): string | Uint8Array {
    const first = body[0];
    return first !== undefined && first < SPACE && !TEXT_CONTROLS.has(first)
      ? body
      : this._view(body).toString('utf8');
  }

  write(value: string | Uint8Array): Buffer {
    return typeof value === 'string' ? Buffer.from(value, 'utf8') : this._view(value);
  }

  /** The bytes as a `Buffer` over the same memory. */
  private _view(bytes: Uint8Array): Buffer {
    return Buffer.isBuffer(bytes)
      ? bytes
      : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }
}

/** The value of a message between a driver and its library. */
export const wireValueTool: WireValueTool = new WireValueToolImpl();
