import { BufferReader } from '../buffer-io.js';
import type { ErrorCode } from '../error-codes.js';
import { MalformedFrameError } from '../frame.js';
import { PartsWriter } from '../parts-writer.js';

/** acks on the wire: 0, 1, or −1 for "all". */
export type Acks = 0 | 1 | -1;

// ---------------------------------------------------------------------------------------------------
// Produce (apiKey 0)
//   request:  int16 acks | int32 timeoutMs | int32 topicCount
//             { string topic | int32 partitionCount { int32 partition | bytes records } }
//   response: int16 errorCode | int32 topicCount
//             { string topic | int32 partitionCount
//               { int32 partition | int16 errorCode | int64 baseOffset | int64 logStartOffset
//                 | nullable string errorMessage } }
// ---------------------------------------------------------------------------------------------------

export interface ProducePartitionData {
  partition: number;
  /** Exactly one record batch. */
  records: Buffer;
}

export interface ProduceRequest {
  acks: Acks;
  timeoutMs: number;
  topics: { topic: string; partitions: ProducePartitionData[] }[];
}

export interface ProducePartitionResponse {
  partition: number;
  errorCode: ErrorCode;
  baseOffset: number;
  logStartOffset: number;
  errorMessage: string | null;
}

export interface ProduceResponse {
  errorCode: ErrorCode;
  topics: { topic: string; partitions: ProducePartitionResponse[] }[];
}

function decodeWith<T>(body: Buffer, what: string, read: (r: BufferReader) => T): T {
  const r = new BufferReader(body);
  try {
    const value = read(r);
    if (r.remaining !== 0) throw new RangeError(`${r.remaining} trailing bytes`);
    return value;
  } catch (err) {
    throw new MalformedFrameError(`Malformed ${what}: ${(err as Error).message}`);
  }
}

function readArray<T>(r: BufferReader, item: () => T): T[] {
  const n = r.readInt32();
  if (n < 0 || n > r.remaining) throw new RangeError(`Bad array length ${n}`);
  const out: T[] = [];
  for (let i = 0; i < n; i++) out.push(item());
  return out;
}

export function encodeProduceRequest(req: ProduceRequest): Buffer[] {
  const w = new PartsWriter().writeInt16(req.acks).writeInt32(req.timeoutMs).writeInt32(req.topics.length);
  for (const t of req.topics) {
    w.writeString(t.topic).writeInt32(t.partitions.length);
    for (const p of t.partitions) w.writeInt32(p.partition).writeBytesRef(p.records);
  }
  return w.toParts();
}

export function decodeProduceRequest(body: Buffer): ProduceRequest {
  return decodeWith(body, 'Produce request', (r) => {
    const acks = r.readInt16();
    if (acks !== 0 && acks !== 1 && acks !== -1) throw new RangeError(`Invalid acks ${acks}`);
    return {
      acks,
      timeoutMs: r.readInt32(),
      topics: readArray(r, () => ({
        topic: r.readString(),
        partitions: readArray(r, () => {
          const partition = r.readInt32();
          const records = r.readBytes();
          if (records === null) throw new RangeError('Null records');
          return { partition, records };
        }),
      })),
    };
  });
}

export function encodeProduceResponse(res: ProduceResponse): Buffer[] {
  const w = new PartsWriter().writeInt16(res.errorCode).writeInt32(res.topics.length);
  for (const t of res.topics) {
    w.writeString(t.topic).writeInt32(t.partitions.length);
    for (const p of t.partitions) {
      w.writeInt32(p.partition)
        .writeInt16(p.errorCode)
        .writeInt64(p.baseOffset)
        .writeInt64(p.logStartOffset)
        .writeNullableString(p.errorMessage);
    }
  }
  return w.toParts();
}

export function decodeProduceResponse(body: Buffer): ProduceResponse {
  return decodeWith(body, 'Produce response', (r) => ({
    errorCode: r.readInt16() as ErrorCode,
    topics: readArray(r, () => ({
      topic: r.readString(),
      partitions: readArray(r, () => ({
        partition: r.readInt32(),
        errorCode: r.readInt16() as ErrorCode,
        baseOffset: r.readInt64(),
        logStartOffset: r.readInt64(),
        errorMessage: r.readNullableString(),
      })),
    })),
  }));
}

// ---------------------------------------------------------------------------------------------------
// Fetch (apiKey 1)
//   request:  int32 replicaId | int32 maxWaitMs | int32 minBytes | int32 maxBytes | int32 topicCount
//             { string topic | int32 partitionCount
//               { int32 partition | int32 currentLeaderEpoch | int64 fetchOffset | int32 partitionMaxBytes } }
//   response: int16 errorCode | int32 topicCount
//             { string topic | int32 partitionCount
//               { int32 partition | int16 errorCode | int64 highWatermark | int64 logStartOffset
//                 | int64 logEndOffset | bytes records } }
// replicaId is −1 for consumers and the follower's broker id for replica fetches.
// ---------------------------------------------------------------------------------------------------

export const CONSUMER_REPLICA_ID = -1;

export interface FetchPartitionRequest {
  partition: number;
  /** −1 when the client does not know it. */
  currentLeaderEpoch: number;
  fetchOffset: number;
  partitionMaxBytes: number;
}

export interface FetchRequest {
  replicaId: number;
  maxWaitMs: number;
  minBytes: number;
  maxBytes: number;
  topics: { topic: string; partitions: FetchPartitionRequest[] }[];
}

export interface FetchPartitionResponse {
  partition: number;
  errorCode: ErrorCode;
  highWatermark: number;
  logStartOffset: number;
  logEndOffset: number;
  /** Whole raw record batches. */
  records: Buffer;
}

export interface FetchResponse {
  errorCode: ErrorCode;
  topics: { topic: string; partitions: FetchPartitionResponse[] }[];
}

export function encodeFetchRequest(req: FetchRequest): Buffer[] {
  const w = new PartsWriter()
    .writeInt32(req.replicaId)
    .writeInt32(req.maxWaitMs)
    .writeInt32(req.minBytes)
    .writeInt32(req.maxBytes)
    .writeInt32(req.topics.length);
  for (const t of req.topics) {
    w.writeString(t.topic).writeInt32(t.partitions.length);
    for (const p of t.partitions) {
      w.writeInt32(p.partition)
        .writeInt32(p.currentLeaderEpoch)
        .writeInt64(p.fetchOffset)
        .writeInt32(p.partitionMaxBytes);
    }
  }
  return w.toParts();
}

export function decodeFetchRequest(body: Buffer): FetchRequest {
  return decodeWith(body, 'Fetch request', (r) => ({
    replicaId: r.readInt32(),
    maxWaitMs: r.readInt32(),
    minBytes: r.readInt32(),
    maxBytes: r.readInt32(),
    topics: readArray(r, () => ({
      topic: r.readString(),
      partitions: readArray(r, () => ({
        partition: r.readInt32(),
        currentLeaderEpoch: r.readInt32(),
        fetchOffset: r.readInt64(),
        partitionMaxBytes: r.readInt32(),
      })),
    })),
  }));
}

export function encodeFetchResponse(res: FetchResponse): Buffer[] {
  const w = new PartsWriter().writeInt16(res.errorCode).writeInt32(res.topics.length);
  for (const t of res.topics) {
    w.writeString(t.topic).writeInt32(t.partitions.length);
    for (const p of t.partitions) {
      w.writeInt32(p.partition)
        .writeInt16(p.errorCode)
        .writeInt64(p.highWatermark)
        .writeInt64(p.logStartOffset)
        .writeInt64(p.logEndOffset)
        .writeBytesRef(p.records);
    }
  }
  return w.toParts();
}

export function decodeFetchResponse(body: Buffer): FetchResponse {
  return decodeWith(body, 'Fetch response', (r) => ({
    errorCode: r.readInt16() as ErrorCode,
    topics: readArray(r, () => ({
      topic: r.readString(),
      partitions: readArray(r, () => ({
        partition: r.readInt32(),
        errorCode: r.readInt16() as ErrorCode,
        highWatermark: r.readInt64(),
        logStartOffset: r.readInt64(),
        logEndOffset: r.readInt64(),
        records: r.readBytes() ?? Buffer.alloc(0),
      })),
    })),
  }));
}
