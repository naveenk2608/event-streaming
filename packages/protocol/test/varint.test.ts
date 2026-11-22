import fc from 'fast-check';
import { describe, expect, it } from 'vitest';
import {
  BufferReader,
  BufferWriter,
  MAX_VARINT_MAGNITUDE,
  readVarint,
  varintSize,
  writeVarint,
  zigZagDecode,
  zigZagEncode,
} from '@tributary/protocol';

const encode = (n: number): number[] => {
  const buf = Buffer.alloc(10);
  const end = writeVarint(buf, 0, n);
  return [...buf.subarray(0, end)];
};

describe('zig-zag varints', () => {
  it('matches the Protocol Buffers encoding for known values', () => {
    expect(encode(0)).toEqual([0x00]);
    expect(encode(-1)).toEqual([0x01]);
    expect(encode(1)).toEqual([0x02]);
    expect(encode(-2)).toEqual([0x03]);
    expect(encode(63)).toEqual([0x7e]);
    expect(encode(-64)).toEqual([0x7f]);
    expect(encode(64)).toEqual([0x80, 0x01]);
    expect(encode(150)).toEqual([0xac, 0x02]);
    expect(encode(2 ** 31 - 1)).toEqual([0xfe, 0xff, 0xff, 0xff, 0x0f]);
    expect(encode(-(2 ** 31))).toEqual([0xff, 0xff, 0xff, 0xff, 0x0f]);
  });

  it('zig-zag maps signed to unsigned and back', () => {
    expect([0, -1, 1, -2, 2].map(zigZagEncode)).toEqual([0, 1, 2, 3, 4]);
    expect([0, 1, 2, 3, 4].map(zigZagDecode)).toEqual([0, -1, 1, -2, 2]);
  });

  it('round-trips any value within the supported range and reports its size', () => {
    fc.assert(
      fc.property(fc.integer({ min: -MAX_VARINT_MAGNITUDE, max: MAX_VARINT_MAGNITUDE }), (n) => {
        const buf = Buffer.alloc(10);
        const end = writeVarint(buf, 0, n);
        expect(end).toBe(varintSize(n));
        const { value, next } = readVarint(buf, 0);
        expect(value).toBe(n);
        expect(next).toBe(end);
      }),
      { numRuns: 2000 },
    );
  });

  it('handles values beyond 32 bits, such as timestamp deltas', () => {
    for (const n of [2 ** 32, -(2 ** 40), 1_700_000_000_000, MAX_VARINT_MAGNITUDE, -MAX_VARINT_MAGNITUDE]) {
      const buf = Buffer.alloc(10);
      writeVarint(buf, 0, n);
      expect(readVarint(buf, 0).value).toBe(n);
    }
  });

  it('rejects values outside the supported range and non-integers', () => {
    const buf = Buffer.alloc(10);
    expect(() => writeVarint(buf, 0, MAX_VARINT_MAGNITUDE + 1)).toThrow(RangeError);
    expect(() => writeVarint(buf, 0, 1.5)).toThrow(RangeError);
  });

  it('throws on truncated or overlong input instead of reading garbage', () => {
    expect(() => readVarint(Buffer.from([0x80]), 0)).toThrow(/truncated/i);
    expect(() => readVarint(Buffer.from([0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f]), 0)).toThrow(
      /too long/i,
    );
  });
});

describe('BufferWriter and BufferReader', () => {
  it('round-trips fixed-width integers, varints, bytes and strings', () => {
    const w = new BufferWriter(4);
    w.writeInt8(-5)
      .writeInt16(-300)
      .writeInt32(-70_000)
      .writeUInt32(0xfedcba98)
      .writeInt64(-(2 ** 50))
      .writeInt64(9_007_199_254_740_991)
      .writeVarint(-12345)
      .writeVarBytes(Buffer.from('key'))
      .writeVarBytes(null)
      .writeString('héllo')
      .writeNullableString(null)
      .writeRaw(Buffer.from([1, 2, 3]));
    const r = new BufferReader(w.toBuffer());
    expect(r.readInt8()).toBe(-5);
    expect(r.readInt16()).toBe(-300);
    expect(r.readInt32()).toBe(-70_000);
    expect(r.readUInt32()).toBe(0xfedcba98);
    expect(r.readInt64()).toBe(-(2 ** 50));
    expect(r.readInt64()).toBe(9_007_199_254_740_991);
    expect(r.readVarint()).toBe(-12345);
    expect(r.readVarBytes()?.toString()).toBe('key');
    expect(r.readVarBytes()).toBeNull();
    expect(r.readString()).toBe('héllo');
    expect(r.readNullableString()).toBeNull();
    expect([...r.readRaw(3)]).toEqual([1, 2, 3]);
    expect(r.remaining).toBe(0);
  });

  it('throws a RangeError rather than reading past the end', () => {
    const r = new BufferReader(Buffer.from([0, 0, 1]));
    expect(() => r.readInt32()).toThrow(RangeError);
    const r2 = new BufferReader(Buffer.from([0x06, 0x61]));
    expect(() => r2.readVarBytes()).toThrow(RangeError);
  });

  it('refuses int64 values JavaScript numbers cannot hold exactly', () => {
    const buf = Buffer.alloc(8);
    buf.writeBigInt64BE(2n ** 62n);
    expect(() => new BufferReader(buf).readInt64()).toThrow(RangeError);
    expect(() => new BufferWriter().writeInt64(2 ** 60)).toThrow(RangeError);
  });
});
