import fc from 'fast-check';
import { describe, expect, it } from 'vitest';
import {
  BATCH_HEADER_SIZE,
  BatchField,
  COMPACTED_ATTRIBUTE,
  Compression,
  CorruptRecordBatchError,
  crc32,
  decodeRecordBatch,
  decodeRecordBatchSync,
  encodeCompactedBatch,
  encodeRecordBatch,
  encodeRecordBatchSync,
  isCompacted,
  nextOffsetAfter,
  readBatchHeader,
  scanBatches,
  stampBatch,
  validateBatch,
  type ProducedRecord,
} from '@tributary/protocol';

const rec = (key: string | null, value: string | null, timestamp = 1_700_000_000_000): ProducedRecord => ({
  key: key === null ? null : Buffer.from(key),
  value: value === null ? null : Buffer.from(value),
  timestamp,
});

const recordArb = fc.record({
  key: fc.option(
    fc.uint8Array({ maxLength: 40 }).map((a) => Buffer.from(a)),
    { nil: null },
  ),
  value: fc.option(
    fc.uint8Array({ maxLength: 300 }).map((a) => Buffer.from(a)),
    { nil: null },
  ),
  headers: fc.array(
    fc.record({
      key: fc.string({ maxLength: 12 }),
      value: fc.option(
        fc.uint8Array({ maxLength: 20 }).map((a) => Buffer.from(a)),
        { nil: null },
      ),
    }),
    { maxLength: 3 },
  ),
  timestamp: fc.integer({ min: 0, max: 2 ** 42 }),
});

describe('record batch layout', () => {
  it('has the 60-byte big-endian header from the plan, field by field', () => {
    const buf = encodeRecordBatchSync([rec('k', 'v', 1000), rec(null, 'w', 1500)], {
      baseOffset: 42,
      leaderEpoch: 7,
      producerId: 9,
      producerEpoch: 2,
      baseSequence: 11,
    });
    expect(BATCH_HEADER_SIZE).toBe(60);
    expect(buf.readBigInt64BE(0)).toBe(42n); // baseOffset
    expect(buf.readInt32BE(8)).toBe(buf.length - 12); // batchLength: bytes after this field
    expect(buf.readInt32BE(12)).toBe(7); // leaderEpoch
    expect(buf.readInt16BE(20)).toBe(0); // attributes: no compression
    expect(buf.readInt32BE(22)).toBe(1); // lastOffsetDelta = recordCount - 1
    expect(buf.readBigInt64BE(26)).toBe(1000n); // firstTimestamp
    expect(buf.readBigInt64BE(34)).toBe(1500n); // maxTimestamp
    expect(buf.readBigInt64BE(42)).toBe(9n); // producerId
    expect(buf.readInt16BE(50)).toBe(2); // producerEpoch
    expect(buf.readInt32BE(52)).toBe(11); // baseSequence
    expect(buf.readInt32BE(56)).toBe(2); // recordCount
    expect(BatchField).toMatchObject({ crc: 16, attributes: 20, recordCount: 56 });
  });

  it('encodes each record as varint fields in the documented order', () => {
    const buf = encodeRecordBatchSync([rec('ab', 'xyz', 5000)]);
    const r = buf.subarray(BATCH_HEADER_SIZE);
    // length, attributes, timestampDelta, offsetDelta, keyLength, key, valueLength, value, headerCount
    const body = [0x00, 0x00, 0x00, 0x04, 0x61, 0x62, 0x06, 0x78, 0x79, 0x7a, 0x00];
    expect([...r]).toEqual([body.length * 2, ...body]);
  });

  it('defaults producer fields to -1 for non-idempotent producers', () => {
    const header = readBatchHeader(encodeRecordBatchSync([rec('k', 'v')]));
    expect(header).toMatchObject({ producerId: -1, producerEpoch: -1, baseSequence: -1, leaderEpoch: -1 });
  });

  it('refuses to encode an empty batch', () => {
    expect(() => encodeRecordBatchSync([])).toThrow(/at least one record/);
  });
});

describe('record batch round trip', () => {
  it('decodes absolute offsets, timestamps, null keys and values, and headers', async () => {
    const buf = await encodeRecordBatch(
      [
        { key: Buffer.from('user-42'), value: Buffer.from('{"total":1299}'), timestamp: 2000 },
        { key: null, value: null, timestamp: 1990, headers: [{ key: 'trace', value: Buffer.from('abc') }] },
        {
          key: Buffer.alloc(0),
          value: Buffer.alloc(0),
          timestamp: 2100,
          headers: [{ key: 'h', value: null }],
        },
      ],
      { baseOffset: 100 },
    );
    const { header, records } = await decodeRecordBatch(buf);
    expect(header).toMatchObject({
      baseOffset: 100,
      recordCount: 3,
      firstTimestamp: 2000,
      maxTimestamp: 2100,
    });
    expect(records.map((r) => r.offset)).toEqual([100, 101, 102]);
    expect(records.map((r) => r.timestamp)).toEqual([2000, 1990, 2100]);
    expect(records[0]?.key?.toString()).toBe('user-42');
    expect(records[1]).toMatchObject({ key: null, value: null });
    expect(records[1]?.headers).toEqual([{ key: 'trace', value: Buffer.from('abc') }]);
    expect(records[2]).toMatchObject({ key: Buffer.alloc(0), value: Buffer.alloc(0) });
    expect(records[2]?.headers).toEqual([{ key: 'h', value: null }]);
  });

  it('round-trips arbitrary records with and without gzip', () => {
    fc.assert(
      fc.property(
        fc.array(recordArb, { minLength: 1, maxLength: 30 }),
        fc.constantFrom(Compression.None, Compression.Gzip),
        fc.integer({ min: 0, max: 2 ** 40 }),
        (records, compression, baseOffset) => {
          const buf = encodeRecordBatchSync(records, { compression, baseOffset });
          const { header, records: out } = decodeRecordBatchSync(buf);
          expect(header.compression).toBe(compression);
          expect(header.recordCount).toBe(records.length);
          expect(header.maxTimestamp).toBe(Math.max(...records.map((r) => r.timestamp ?? 0)));
          expect(out).toEqual(
            records.map((r, i) => ({
              offset: baseOffset + i,
              timestamp: r.timestamp,
              key: r.key,
              value: r.value,
              headers: r.headers,
            })),
          );
        },
      ),
      { numRuns: 300 },
    );
  });

  it('gzip shrinks compressible values and stores the codec in attributes bits 0-2', async () => {
    const records = Array.from({ length: 50 }, (_, i) => rec(`k${i}`, 'x'.repeat(500)));
    const plain = await encodeRecordBatch(records);
    const gz = await encodeRecordBatch(records, { compression: Compression.Gzip });
    expect(gz.length).toBeLessThan(plain.length / 5);
    expect(gz.readInt16BE(BatchField.attributes) & 0b111).toBe(1);
    expect((await decodeRecordBatch(gz)).records).toEqual((await decodeRecordBatch(plain)).records);
  });
});

describe('validation and stamping', () => {
  it('stamps baseOffset and leaderEpoch in place without invalidating the CRC', () => {
    const buf = encodeRecordBatchSync([rec('a', '1'), rec('b', '2')]);
    const crcBefore = buf.readUInt32BE(BatchField.crc);
    stampBatch(buf, 5_000_000_000, 12);
    expect(buf.readUInt32BE(BatchField.crc)).toBe(crcBefore);
    const header = validateBatch(buf);
    expect(header).toMatchObject({ baseOffset: 5_000_000_000, leaderEpoch: 12, lastOffsetDelta: 1 });
    expect(decodeRecordBatchSync(buf).records.map((r) => r.offset)).toEqual([5_000_000_000, 5_000_000_001]);
  });

  it('detects any single corrupted byte covered by the CRC', () => {
    const original = encodeRecordBatchSync([rec('key', 'some value'), rec(null, 'another')], {
      compression: Compression.None,
    });
    fc.assert(
      fc.property(
        fc.integer({ min: BatchField.attributes, max: original.length - 1 }),
        fc.integer({ min: 1, max: 255 }),
        (pos, flip) => {
          const buf = Buffer.from(original);
          buf[pos] = (buf[pos] as number) ^ flip;
          expect(() => validateBatch(buf)).toThrow(CorruptRecordBatchError);
        },
      ),
      { numRuns: 500 },
    );
  });

  it('rejects truncated batches, a wrong batchLength and inconsistent counts', () => {
    const buf = encodeRecordBatchSync([rec('a', '1'), rec('b', '2')]);
    for (const len of [0, 10, 59, 60, buf.length - 1]) {
      expect(() => validateBatch(buf.subarray(0, len))).toThrow(CorruptRecordBatchError);
      expect(() => decodeRecordBatchSync(buf.subarray(0, len))).toThrow(CorruptRecordBatchError);
    }
    const longer = Buffer.concat([buf, Buffer.from([0])]);
    expect(() => validateBatch(longer)).toThrow(/batchLength/);
    const badCount = Buffer.from(buf);
    badCount.writeInt32BE(3, BatchField.lastOffsetDelta);
    expect(() => validateBatch(badCount)).toThrow(CorruptRecordBatchError);
  });

  it('decodes random garbage only by throwing CorruptRecordBatchError', () => {
    fc.assert(
      fc.property(fc.uint8Array({ maxLength: 200 }), (bytes) => {
        try {
          decodeRecordBatchSync(Buffer.from(bytes), { verifyCrc: false });
        } catch (err) {
          expect(err).toBeInstanceOf(CorruptRecordBatchError);
        }
      }),
      { numRuns: 500 },
    );
  });
});

describe('scanBatches', () => {
  it('walks consecutive batches and stops before a partial one', () => {
    const a = encodeRecordBatchSync([rec('a', '1')], { baseOffset: 0 });
    const b = encodeRecordBatchSync([rec('b', '2'), rec('c', '3')], { baseOffset: 1 });
    const c = encodeRecordBatchSync([rec('d', '4')], { baseOffset: 3 });
    const log = Buffer.concat([a, b, c.subarray(0, c.length - 3)]);
    const found = [...scanBatches(log)];
    expect(found.map((f) => [f.position, f.size, f.header.baseOffset])).toEqual([
      [0, a.length, 0],
      [a.length, b.length, 1],
    ]);
  });
});

describe('compacted batches', () => {
  const source = async () => {
    const batch = encodeRecordBatchSync(
      [0, 1, 2, 3, 4].map((i) => ({
        key: Buffer.from(`k${i % 2}`),
        value: Buffer.from(`v${i}`),
        timestamp: 1000 + i,
      })),
      { baseOffset: 100, leaderEpoch: 3, producerId: 7, producerEpoch: 1, baseSequence: 20 },
    );
    stampBatch(batch, 100, 3);
    return decodeRecordBatch(batch);
  };

  it('keeps the offset range, epoch and producer fields with only the surviving records', async () => {
    const { header, records } = await source();
    const compacted = await encodeCompactedBatch([records[3]!, records[4]!], header);
    const decoded = await decodeRecordBatch(compacted);
    expect(isCompacted(decoded.header)).toBe(true);
    expect(decoded.header).toMatchObject({
      baseOffset: 100,
      lastOffsetDelta: 4,
      recordCount: 2,
      leaderEpoch: 3,
      producerId: 7,
      producerEpoch: 1,
      baseSequence: 20,
      firstTimestamp: 1000,
      maxTimestamp: 1004,
    });
    expect(nextOffsetAfter(decoded.header)).toBe(105);
    expect(decoded.records.map((r) => [r.offset, r.timestamp, r.value?.toString()])).toEqual([
      [103, 1003, 'v3'],
      [104, 1004, 'v4'],
    ]);
  });

  it('can hold no records at all, keeping the range for offsets and producer state', async () => {
    const { header } = await source();
    const empty = await encodeCompactedBatch([], header);
    const decoded = decodeRecordBatchSync(empty);
    expect([decoded.header.recordCount, decoded.header.lastOffsetDelta, decoded.records]).toEqual([0, 4, []]);
  });

  it('re-compresses gzip batches', async () => {
    const batch = encodeRecordBatchSync(
      [0, 1, 2].map((i) => ({ key: null, value: Buffer.from(`v${i}`.repeat(50)), timestamp: 5 })),
      { compression: Compression.Gzip },
    );
    const { header, records } = await decodeRecordBatch(batch);
    const decoded = await decodeRecordBatch(await encodeCompactedBatch([records[0]!, records[2]!], header));
    expect(decoded.header.compression).toBe(Compression.Gzip);
    expect(decoded.records.map((r) => r.offset)).toEqual([0, 2]);
  });

  it('rejects counts and deltas that only a compacted batch may have, unless it is marked compacted', async () => {
    const { header, records } = await source();
    const compacted = await encodeCompactedBatch([records[1]!], header);
    expect(() => validateBatch(compacted)).not.toThrow();
    // Clearing the attribute (and fixing the CRC) makes the same bytes an invalid ordinary batch.
    const plain = Buffer.from(compacted);
    plain.writeInt16BE(plain.readInt16BE(20) & ~COMPACTED_ATTRIBUTE, 20);
    plain.writeUInt32BE(crc32(plain.subarray(20)), 16);
    expect(() => validateBatch(plain)).toThrow(CorruptRecordBatchError);
    await expect(encodeCompactedBatch([records[2]!, records[1]!], header)).rejects.toThrow(RangeError);
  });
});
