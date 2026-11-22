/**
 * Zig-zag base-128 varints, as in Protocol Buffers. Values are JavaScript numbers, so the supported range
 * is ±(2^52 − 1): zig-zag doubles the magnitude and the result must stay a safe integer. That covers every
 * length, offset delta and timestamp delta the record format carries.
 */
export const MAX_VARINT_MAGNITUDE = 2 ** 52 - 1;

/** The longest encoding of a value in range: 54 bits / 7 bits per byte. */
export const MAX_VARINT_BYTES = 8;

const TWO_31 = 2 ** 31;

export function zigZagEncode(n: number): number {
  return n >= 0 ? n * 2 : -n * 2 - 1;
}

export function zigZagDecode(z: number): number {
  return z % 2 === 0 ? z / 2 : -(z + 1) / 2;
}

function check(n: number): void {
  if (!Number.isInteger(n) || n > MAX_VARINT_MAGNITUDE || n < -MAX_VARINT_MAGNITUDE) {
    throw new RangeError(`Varint value ${n} is not an integer within ±${MAX_VARINT_MAGNITUDE}`);
  }
}

/** Bytes needed to encode `n`. */
export function varintSize(n: number): number {
  check(n);
  let z = zigZagEncode(n);
  let size = 1;
  while (z >= 128) {
    z = Math.floor(z / 128);
    size += 1;
  }
  return size;
}

/** Writes `n` at `offset` and returns the offset just past it. The caller guarantees room. */
export function writeVarint(buf: Buffer, offset: number, n: number): number {
  check(n);
  let z = zigZagEncode(n);
  let pos = offset;
  // Above 2^31 bit operations would truncate, so use arithmetic until the value is small.
  while (z >= TWO_31) {
    buf[pos++] = (z % 128) | 0x80;
    z = Math.floor(z / 128);
  }
  while (z >= 0x80) {
    buf[pos++] = (z & 0x7f) | 0x80;
    z >>>= 7;
  }
  buf[pos++] = z;
  return pos;
}

export interface VarintRead {
  value: number;
  next: number;
}

/** Reads a varint at `offset`. Throws on truncated input or an encoding longer than the supported range. */
export function readVarint(buf: Buffer, offset: number): VarintRead {
  let z = 0;
  let multiplier = 1;
  let pos = offset;
  for (let i = 0; ; i++) {
    if (i >= MAX_VARINT_BYTES) {
      throw new RangeError(`Varint at offset ${offset} is too long`);
    }
    if (pos >= buf.length) {
      throw new RangeError(`Varint at offset ${offset} is truncated`);
    }
    const byte = buf[pos++] as number;
    z += (byte & 0x7f) * multiplier;
    if ((byte & 0x80) === 0) break;
    multiplier *= 128;
  }
  if (z > Number.MAX_SAFE_INTEGER) {
    throw new RangeError(`Varint at offset ${offset} is too long`);
  }
  return { value: zigZagDecode(z), next: pos };
}
