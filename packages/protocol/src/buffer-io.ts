import { readVarint, varintSize, writeVarint } from './varint.js';

const TWO_32 = 2 ** 32;

function checkInt64(n: number): void {
  if (!Number.isSafeInteger(n)) {
    throw new RangeError(`int64 value ${n} is not a safe JavaScript integer`);
  }
}

/** Writes an int64 held in a JavaScript number. Offsets, timestamps and producer ids stay below 2^53. */
export function writeInt64(buf: Buffer, offset: number, n: number): void {
  checkInt64(n);
  const hi = Math.floor(n / TWO_32);
  const lo = n - hi * TWO_32;
  buf.writeInt32BE(hi, offset);
  buf.writeUInt32BE(lo, offset + 4);
}

/** Reads an int64 into a JavaScript number; throws if it cannot be represented exactly. */
export function readInt64(buf: Buffer, offset: number): number {
  const hi = buf.readInt32BE(offset);
  const lo = buf.readUInt32BE(offset + 4);
  const n = hi * TWO_32 + lo;
  if (!Number.isSafeInteger(n)) {
    throw new RangeError(`int64 at offset ${offset} does not fit in a safe JavaScript integer`);
  }
  return n;
}

/** A growable big-endian writer for protocol bodies and records. */
export class BufferWriter {
  private buf: Buffer;
  private pos = 0;

  constructor(initialSize = 256) {
    this.buf = Buffer.allocUnsafe(Math.max(initialSize, 16));
  }

  get length(): number {
    return this.pos;
  }

  /** Forgets what was written so the writer can be reused; keeps the allocated memory. */
  reset(): this {
    this.pos = 0;
    return this;
  }

  private ensure(extra: number): void {
    const needed = this.pos + extra;
    if (needed <= this.buf.length) return;
    let size = this.buf.length * 2;
    while (size < needed) size *= 2;
    const next = Buffer.allocUnsafe(size);
    this.buf.copy(next, 0, 0, this.pos);
    this.buf = next;
  }

  writeInt8(n: number): this {
    this.ensure(1);
    this.buf.writeInt8(n, this.pos);
    this.pos += 1;
    return this;
  }

  writeInt16(n: number): this {
    this.ensure(2);
    this.buf.writeInt16BE(n, this.pos);
    this.pos += 2;
    return this;
  }

  writeInt32(n: number): this {
    this.ensure(4);
    this.buf.writeInt32BE(n, this.pos);
    this.pos += 4;
    return this;
  }

  writeUInt32(n: number): this {
    this.ensure(4);
    this.buf.writeUInt32BE(n, this.pos);
    this.pos += 4;
    return this;
  }

  writeInt64(n: number): this {
    this.ensure(8);
    writeInt64(this.buf, this.pos, n);
    this.pos += 8;
    return this;
  }

  writeVarint(n: number): this {
    this.ensure(varintSize(n));
    this.pos = writeVarint(this.buf, this.pos, n);
    return this;
  }

  /** Varint length (−1 for null) followed by the bytes. */
  writeVarBytes(bytes: Buffer | null): this {
    if (bytes === null) return this.writeVarint(-1);
    this.writeVarint(bytes.length);
    return this.writeRaw(bytes);
  }

  /** int16 length followed by UTF-8 bytes. */
  writeString(s: string): this {
    const len = Buffer.byteLength(s, 'utf8');
    if (len > 0x7fff) throw new RangeError(`String of ${len} bytes is too long for an int16 length`);
    this.writeInt16(len);
    this.ensure(len);
    this.buf.write(s, this.pos, len, 'utf8');
    this.pos += len;
    return this;
  }

  /** Like writeString, with length −1 for null. */
  writeNullableString(s: string | null): this {
    if (s === null) return this.writeInt16(-1);
    return this.writeString(s);
  }

  /** int32 length followed by the bytes; −1 for null. */
  writeBytes(bytes: Buffer | null): this {
    if (bytes === null) return this.writeInt32(-1);
    this.writeInt32(bytes.length);
    return this.writeRaw(bytes);
  }

  writeRaw(bytes: Uint8Array): this {
    this.ensure(bytes.length);
    this.buf.set(bytes, this.pos);
    this.pos += bytes.length;
    return this;
  }

  /** The bytes written so far. The returned buffer shares memory with the writer until it grows again. */
  toBuffer(): Buffer {
    return this.buf.subarray(0, this.pos);
  }
}

/** A bounds-checked big-endian reader. Every read past the end throws a RangeError. */
export class BufferReader {
  private pos: number;

  constructor(
    private readonly buf: Buffer,
    offset = 0,
    private readonly end = buf.length,
  ) {
    this.pos = offset;
  }

  get offset(): number {
    return this.pos;
  }

  get remaining(): number {
    return this.end - this.pos;
  }

  private need(n: number): void {
    if (n < 0 || this.pos + n > this.end) {
      throw new RangeError(`Need ${n} bytes at offset ${this.pos} but only ${this.end - this.pos} remain`);
    }
  }

  readInt8(): number {
    this.need(1);
    const v = this.buf.readInt8(this.pos);
    this.pos += 1;
    return v;
  }

  readInt16(): number {
    this.need(2);
    const v = this.buf.readInt16BE(this.pos);
    this.pos += 2;
    return v;
  }

  readInt32(): number {
    this.need(4);
    const v = this.buf.readInt32BE(this.pos);
    this.pos += 4;
    return v;
  }

  readUInt32(): number {
    this.need(4);
    const v = this.buf.readUInt32BE(this.pos);
    this.pos += 4;
    return v;
  }

  readInt64(): number {
    this.need(8);
    const v = readInt64(this.buf, this.pos);
    this.pos += 8;
    return v;
  }

  readVarint(): number {
    const { value, next } = readVarint(this.buf, this.pos);
    if (next > this.end) throw new RangeError(`Varint at offset ${this.pos} runs past the end`);
    this.pos = next;
    return value;
  }

  readVarBytes(): Buffer | null {
    const len = this.readVarint();
    if (len === -1) return null;
    return this.readRaw(len);
  }

  readString(): string {
    const len = this.readInt16();
    if (len < 0) throw new RangeError(`Negative string length ${len} at offset ${this.pos - 2}`);
    return this.readRaw(len).toString('utf8');
  }

  readNullableString(): string | null {
    const len = this.readInt16();
    if (len === -1) return null;
    if (len < 0) throw new RangeError(`Negative string length ${len} at offset ${this.pos - 2}`);
    return this.readRaw(len).toString('utf8');
  }

  readBytes(): Buffer | null {
    const len = this.readInt32();
    if (len === -1) return null;
    return this.readRaw(len);
  }

  /** Returns a view (not a copy) of the next `n` bytes. */
  readRaw(n: number): Buffer {
    this.need(n);
    const v = this.buf.subarray(this.pos, this.pos + n);
    this.pos += n;
    return v;
  }
}
