import { promisify } from 'node:util';
import { gunzip, gunzipSync, gzip, gzipSync } from 'node:zlib';
import { BufferReader, BufferWriter, readInt64, writeInt64 } from './buffer-io.js';
import { crc32 } from './crc32.js';

/**
 * The record batch format from docs/PLAN.md ("Record batch format"). All integers are big-endian and the
 * fixed header is 60 bytes. The leader stores batches exactly as producers send them, after stamping
 * baseOffset and leaderEpoch, which sit outside the CRC.
 */
export const BATCH_HEADER_SIZE = 60;

/** baseOffset (8) + batchLength (4): the bytes not counted by batchLength. */
export const BATCH_LOG_OVERHEAD = 12;

/** Byte offset of each header field. */
export const BatchField = {
  baseOffset: 0,
  batchLength: 8,
  leaderEpoch: 12,
  crc: 16,
  attributes: 20,
  lastOffsetDelta: 22,
  firstTimestamp: 26,
  maxTimestamp: 34,
  producerId: 42,
  producerEpoch: 50,
  baseSequence: 52,
  recordCount: 56,
} as const;

/** The CRC covers every byte from attributes to the end of the batch. */
const CRC_START = BatchField.attributes;

export const Compression = {
  None: 0,
  Gzip: 1,
} as const;
export type Compression = (typeof Compression)[keyof typeof Compression];

const COMPRESSION_MASK = 0b111;

/**
 * Attribute bit 3: log compaction rewrote this batch (ADR 0007). It keeps its baseOffset and
 * lastOffsetDelta, but records were removed, so recordCount can be lower than lastOffsetDelta + 1 (even 0)
 * and each record's offsetDelta says where it sits. Producers never set it.
 */
export const COMPACTED_ATTRIBUTE = 0b1000;

export function isCompacted(header: RecordBatchHeader): boolean {
  return (header.attributes & COMPACTED_ATTRIBUTE) !== 0;
}

export interface RecordHeader {
  key: string;
  value: Buffer | null;
}

/** A record as a producer hands it over. */
export interface ProducedRecord {
  key: Buffer | null;
  value: Buffer | null;
  headers?: RecordHeader[];
  /** Unix milliseconds; defaults to now. */
  timestamp?: number;
}

/** A record read back from a batch, with its absolute offset and timestamp. */
export interface StoredRecord {
  offset: number;
  timestamp: number;
  key: Buffer | null;
  value: Buffer | null;
  headers: RecordHeader[];
}

export interface RecordBatchHeader {
  baseOffset: number;
  batchLength: number;
  leaderEpoch: number;
  crc: number;
  attributes: number;
  compression: Compression;
  lastOffsetDelta: number;
  firstTimestamp: number;
  maxTimestamp: number;
  producerId: number;
  producerEpoch: number;
  baseSequence: number;
  recordCount: number;
}

export interface EncodeBatchOptions {
  baseOffset?: number;
  leaderEpoch?: number;
  compression?: Compression;
  producerId?: number;
  producerEpoch?: number;
  baseSequence?: number;
}

/** Thrown for any batch that is truncated, inconsistent or fails its CRC. Maps to CORRUPT_MESSAGE. */
export class CorruptRecordBatchError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'CorruptRecordBatchError';
  }
}

const gzipAsync = promisify(gzip);
const gunzipAsync = promisify(gunzip);

interface PreparedRecords {
  raw: Buffer;
  firstTimestamp: number;
  maxTimestamp: number;
  count: number;
}

function encodeRecords(records: readonly ProducedRecord[]): PreparedRecords {
  if (records.length === 0) {
    throw new RangeError('A record batch needs at least one record');
  }
  const now = Date.now();
  const timestamps = records.map((r) => r.timestamp ?? now);
  const firstTimestamp = timestamps[0] as number;
  let maxTimestamp = firstTimestamp;
  for (const t of timestamps) if (t > maxTimestamp) maxTimestamp = t;

  const out = new BufferWriter(records.length * 64);
  const scratch = new BufferWriter(256);
  records.forEach((record, i) => {
    scratch.reset();
    scratch
      .writeInt8(0)
      .writeVarint((timestamps[i] as number) - firstTimestamp)
      .writeVarint(i)
      .writeVarBytes(record.key)
      .writeVarBytes(record.value);
    const headers = record.headers ?? [];
    scratch.writeVarint(headers.length);
    for (const h of headers) {
      scratch.writeVarBytes(Buffer.from(h.key, 'utf8')).writeVarBytes(h.value);
    }
    out.writeVarint(scratch.length).writeRaw(scratch.toBuffer());
  });
  return { raw: out.toBuffer(), firstTimestamp, maxTimestamp, count: records.length };
}

function assemble(prepared: PreparedRecords, recordsSection: Buffer, options: EncodeBatchOptions): Buffer {
  const compression = options.compression ?? Compression.None;
  const buf = Buffer.allocUnsafe(BATCH_HEADER_SIZE + recordsSection.length);
  writeInt64(buf, BatchField.baseOffset, options.baseOffset ?? 0);
  buf.writeInt32BE(buf.length - BATCH_LOG_OVERHEAD, BatchField.batchLength);
  buf.writeInt32BE(options.leaderEpoch ?? -1, BatchField.leaderEpoch);
  buf.writeInt16BE(compression & COMPRESSION_MASK, BatchField.attributes);
  buf.writeInt32BE(prepared.count - 1, BatchField.lastOffsetDelta);
  writeInt64(buf, BatchField.firstTimestamp, prepared.firstTimestamp);
  writeInt64(buf, BatchField.maxTimestamp, prepared.maxTimestamp);
  writeInt64(buf, BatchField.producerId, options.producerId ?? -1);
  buf.writeInt16BE(options.producerEpoch ?? -1, BatchField.producerEpoch);
  buf.writeInt32BE(options.baseSequence ?? -1, BatchField.baseSequence);
  buf.writeInt32BE(prepared.count, BatchField.recordCount);
  recordsSection.copy(buf, BATCH_HEADER_SIZE);
  buf.writeUInt32BE(crc32(buf.subarray(CRC_START)), BatchField.crc);
  return buf;
}

/** Encodes records into one batch; gzip runs on the libuv thread pool. */
export async function encodeRecordBatch(
  records: readonly ProducedRecord[],
  options: EncodeBatchOptions = {},
): Promise<Buffer> {
  const prepared = encodeRecords(records);
  const section = options.compression === Compression.Gzip ? await gzipAsync(prepared.raw) : prepared.raw;
  return assemble(prepared, section, options);
}

/** Synchronous encoding for tests and tools; never use it with gzip on a request path. */
export function encodeRecordBatchSync(
  records: readonly ProducedRecord[],
  options: EncodeBatchOptions = {},
): Buffer {
  const prepared = encodeRecords(records);
  const section = options.compression === Compression.Gzip ? gzipSync(prepared.raw) : prepared.raw;
  return assemble(prepared, section, options);
}

/** Reads the 60-byte header at `position` without looking at the records or checking the CRC. */
export function readBatchHeader(buf: Buffer, position = 0): RecordBatchHeader {
  if (buf.length - position < BATCH_HEADER_SIZE) {
    throw new CorruptRecordBatchError(
      `Batch header needs ${BATCH_HEADER_SIZE} bytes, ${Math.max(0, buf.length - position)} available`,
    );
  }
  const p = position;
  const attributes = buf.readInt16BE(p + BatchField.attributes);
  try {
    return {
      baseOffset: readInt64(buf, p + BatchField.baseOffset),
      batchLength: buf.readInt32BE(p + BatchField.batchLength),
      leaderEpoch: buf.readInt32BE(p + BatchField.leaderEpoch),
      crc: buf.readUInt32BE(p + BatchField.crc),
      attributes,
      compression: (attributes & COMPRESSION_MASK) as Compression,
      lastOffsetDelta: buf.readInt32BE(p + BatchField.lastOffsetDelta),
      firstTimestamp: readInt64(buf, p + BatchField.firstTimestamp),
      maxTimestamp: readInt64(buf, p + BatchField.maxTimestamp),
      producerId: readInt64(buf, p + BatchField.producerId),
      producerEpoch: buf.readInt16BE(p + BatchField.producerEpoch),
      baseSequence: buf.readInt32BE(p + BatchField.baseSequence),
      recordCount: buf.readInt32BE(p + BatchField.recordCount),
    };
  } catch (err) {
    throw new CorruptRecordBatchError(`Unreadable batch header: ${(err as Error).message}`, { cause: err });
  }
}

/** Total bytes of the batch starting at `position`, or undefined if its length field is not there yet. */
export function batchSizeAt(buf: Buffer, position = 0): number | undefined {
  if (buf.length - position < BATCH_LOG_OVERHEAD) return undefined;
  return BATCH_LOG_OVERHEAD + buf.readInt32BE(position + BatchField.batchLength);
}

/**
 * Checks that `buf` holds exactly one well-formed batch: lengths agree, the CRC matches, the counts are
 * consistent and the codec is known. Returns its header. The broker runs this on every produced batch.
 */
export function validateBatch(buf: Buffer): RecordBatchHeader {
  const header = readBatchHeader(buf);
  if (header.batchLength < BATCH_HEADER_SIZE - BATCH_LOG_OVERHEAD) {
    throw new CorruptRecordBatchError(`batchLength ${header.batchLength} is smaller than the header`);
  }
  if (BATCH_LOG_OVERHEAD + header.batchLength !== buf.length) {
    throw new CorruptRecordBatchError(
      `batchLength ${header.batchLength} does not match the ${buf.length - BATCH_LOG_OVERHEAD} bytes present`,
    );
  }
  const actual = crc32(buf.subarray(CRC_START));
  if (actual !== header.crc) {
    throw new CorruptRecordBatchError(`CRC mismatch: header says ${header.crc}, data gives ${actual}`);
  }
  const countsOk = isCompacted(header)
    ? header.recordCount >= 0 && header.lastOffsetDelta >= Math.max(0, header.recordCount - 1)
    : header.recordCount >= 1 && header.lastOffsetDelta === header.recordCount - 1;
  if (!countsOk) {
    throw new CorruptRecordBatchError(
      `Inconsistent counts: recordCount ${header.recordCount}, lastOffsetDelta ${header.lastOffsetDelta}`,
    );
  }
  if (header.compression !== Compression.None && header.compression !== Compression.Gzip) {
    throw new CorruptRecordBatchError(`Unknown compression codec ${header.compression}`);
  }
  return header;
}

/** Writes the leader-assigned baseOffset and leaderEpoch in place. Neither field is covered by the CRC. */
export function stampBatch(buf: Buffer, baseOffset: number, leaderEpoch: number, position = 0): void {
  writeInt64(buf, position + BatchField.baseOffset, baseOffset);
  buf.writeInt32BE(leaderEpoch, position + BatchField.leaderEpoch);
}

/** The offset after the last record of a batch: baseOffset + lastOffsetDelta + 1. */
export function nextOffsetAfter(header: RecordBatchHeader): number {
  return header.baseOffset + header.lastOffsetDelta + 1;
}

export interface ScannedBatch {
  position: number;
  size: number;
  header: RecordBatchHeader;
}

/**
 * Walks consecutive batches in `buf` from `start`, yielding each complete one. Stops silently at a
 * partial batch; it does not check CRCs (use validateBatch for that).
 */
export function* scanBatches(buf: Buffer, start = 0): Generator<ScannedBatch> {
  let position = start;
  for (;;) {
    const size = batchSizeAt(buf, position);
    if (size === undefined || size < BATCH_HEADER_SIZE || position + size > buf.length) return;
    yield { position, size, header: readBatchHeader(buf, position) };
    position += size;
  }
}

export interface DecodeOptions {
  /** Default true. Readers of data already validated on append may skip it. */
  verifyCrc?: boolean;
}

function parseRecords(header: RecordBatchHeader, section: Buffer): StoredRecord[] {
  const records: StoredRecord[] = [];
  const reader = new BufferReader(section);
  const compacted = isCompacted(header);
  let previousDelta = -1;
  try {
    for (let i = 0; i < header.recordCount; i++) {
      const length = reader.readVarint();
      if (length < 0 || length > reader.remaining) {
        throw new RangeError(`Record ${i} claims ${length} bytes, ${reader.remaining} remain`);
      }
      const end = reader.offset + length;
      const r = new BufferReader(section, reader.offset, end);
      r.readInt8();
      const timestampDelta = r.readVarint();
      const offsetDelta = r.readVarint();
      if (compacted) {
        // Removed records leave gaps, but deltas still rise and stay inside the batch's offset range.
        if (offsetDelta <= previousDelta || offsetDelta > header.lastOffsetDelta) {
          throw new RangeError(`Record ${i} has offsetDelta ${offsetDelta} after ${previousDelta}`);
        }
        previousDelta = offsetDelta;
      } else if (offsetDelta !== i) {
        throw new RangeError(`Record ${i} has offsetDelta ${offsetDelta}`);
      }
      const key = r.readVarBytes();
      const value = r.readVarBytes();
      const headerCount = r.readVarint();
      if (headerCount < 0 || headerCount > r.remaining) {
        throw new RangeError(`Record ${i} has an impossible header count ${headerCount}`);
      }
      const headers: RecordHeader[] = [];
      for (let h = 0; h < headerCount; h++) {
        const hk = r.readVarBytes();
        if (hk === null) throw new RangeError(`Record ${i} header ${h} has a null key`);
        headers.push({ key: hk.toString('utf8'), value: r.readVarBytes() });
      }
      if (r.remaining !== 0) throw new RangeError(`Record ${i} has ${r.remaining} trailing bytes`);
      reader.readRaw(length);
      records.push({
        offset: header.baseOffset + offsetDelta,
        timestamp: header.firstTimestamp + timestampDelta,
        key: key && Buffer.from(key),
        value: value && Buffer.from(value),
        headers: headers.map((h) => ({ key: h.key, value: h.value && Buffer.from(h.value) })),
      });
    }
    if (reader.remaining !== 0) throw new RangeError(`${reader.remaining} bytes after the last record`);
  } catch (err) {
    if (err instanceof CorruptRecordBatchError) throw err;
    throw new CorruptRecordBatchError(`Malformed records: ${(err as Error).message}`, { cause: err });
  }
  return records;
}

function checkedHeader(buf: Buffer, options: DecodeOptions): RecordBatchHeader {
  if (options.verifyCrc ?? true) return validateBatch(buf);
  const header = readBatchHeader(buf);
  if (BATCH_LOG_OVERHEAD + header.batchLength !== buf.length) {
    throw new CorruptRecordBatchError(`batchLength ${header.batchLength} does not match the buffer`);
  }
  if (header.compression !== Compression.None && header.compression !== Compression.Gzip) {
    throw new CorruptRecordBatchError(`Unknown compression codec ${header.compression}`);
  }
  return header;
}

export interface DecodedBatch {
  header: RecordBatchHeader;
  records: StoredRecord[];
}

/** Decodes one batch into records; gunzip runs on the libuv thread pool. */
export async function decodeRecordBatch(buf: Buffer, options: DecodeOptions = {}): Promise<DecodedBatch> {
  const header = checkedHeader(buf, options);
  let section = buf.subarray(BATCH_HEADER_SIZE);
  if (header.compression === Compression.Gzip) {
    try {
      section = await gunzipAsync(section);
    } catch (err) {
      throw new CorruptRecordBatchError(`gzip data is corrupt: ${(err as Error).message}`, { cause: err });
    }
  }
  return { header, records: parseRecords(header, section) };
}

/** Synchronous decoding for tests and tools. */
export function decodeRecordBatchSync(buf: Buffer, options: DecodeOptions = {}): DecodedBatch {
  const header = checkedHeader(buf, options);
  let section = buf.subarray(BATCH_HEADER_SIZE);
  if (header.compression === Compression.Gzip) {
    try {
      section = gunzipSync(section);
    } catch (err) {
      throw new CorruptRecordBatchError(`gzip data is corrupt: ${(err as Error).message}`, { cause: err });
    }
  }
  return { header, records: parseRecords(header, section) };
}

/** The fields a compacted batch keeps from the batch it replaces. */
export type CompactedBatchSource = Pick<
  RecordBatchHeader,
  | 'baseOffset'
  | 'leaderEpoch'
  | 'compression'
  | 'lastOffsetDelta'
  | 'firstTimestamp'
  | 'maxTimestamp'
  | 'producerId'
  | 'producerEpoch'
  | 'baseSequence'
>;

/**
 * Re-encodes the records that survived compaction as one batch with the original batch's offsets, epoch,
 * producer fields and timestamps, and the compacted attribute set. `records` must come from that batch,
 * in offset order; it may be empty, which keeps the batch's producer state and offset range alive.
 */
export async function encodeCompactedBatch(
  records: readonly StoredRecord[],
  source: CompactedBatchSource,
): Promise<Buffer> {
  const out = new BufferWriter(records.length * 64 + 16);
  const scratch = new BufferWriter(256);
  let previous = -1;
  for (const record of records) {
    const delta = record.offset - source.baseOffset;
    if (delta <= previous || delta > source.lastOffsetDelta) {
      throw new RangeError(`Record at offset ${record.offset} is outside or out of order in its batch`);
    }
    previous = delta;
    scratch.reset();
    scratch
      .writeInt8(0)
      .writeVarint(record.timestamp - source.firstTimestamp)
      .writeVarint(delta)
      .writeVarBytes(record.key)
      .writeVarBytes(record.value);
    scratch.writeVarint(record.headers.length);
    for (const h of record.headers) scratch.writeVarBytes(Buffer.from(h.key, 'utf8')).writeVarBytes(h.value);
    out.writeVarint(scratch.length).writeRaw(scratch.toBuffer());
  }
  const raw = out.toBuffer();
  const section = source.compression === Compression.Gzip && records.length > 0 ? await gzipAsync(raw) : raw;
  const compression = records.length > 0 ? source.compression : Compression.None;
  const buf = Buffer.allocUnsafe(BATCH_HEADER_SIZE + section.length);
  writeInt64(buf, BatchField.baseOffset, source.baseOffset);
  buf.writeInt32BE(buf.length - BATCH_LOG_OVERHEAD, BatchField.batchLength);
  buf.writeInt32BE(source.leaderEpoch, BatchField.leaderEpoch);
  buf.writeInt16BE((compression & COMPRESSION_MASK) | COMPACTED_ATTRIBUTE, BatchField.attributes);
  buf.writeInt32BE(source.lastOffsetDelta, BatchField.lastOffsetDelta);
  writeInt64(buf, BatchField.firstTimestamp, source.firstTimestamp);
  writeInt64(buf, BatchField.maxTimestamp, source.maxTimestamp);
  writeInt64(buf, BatchField.producerId, source.producerId);
  buf.writeInt16BE(source.producerEpoch, BatchField.producerEpoch);
  buf.writeInt32BE(source.baseSequence, BatchField.baseSequence);
  buf.writeInt32BE(records.length, BatchField.recordCount);
  section.copy(buf, BATCH_HEADER_SIZE);
  buf.writeUInt32BE(crc32(buf.subarray(CRC_START)), BatchField.crc);
  return buf;
}
