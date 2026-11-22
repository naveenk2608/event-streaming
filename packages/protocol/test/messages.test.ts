import { describe, expect, it } from 'vitest';
import {
  createTopicsRequestSchema,
  decodeFetchRequest,
  decodeFetchResponse,
  decodeJson,
  decodeProduceRequest,
  decodeProduceResponse,
  encodeFetchRequest,
  encodeFetchResponse,
  encodeJson,
  encodeProduceRequest,
  encodeProduceResponse,
  encodeRecordBatchSync,
  ErrorCode,
  MalformedFrameError,
  metadataResponseSchema,
  type FetchResponse,
  type ProduceRequest,
} from '@tributary/protocol';

const batch = encodeRecordBatchSync(
  Array.from({ length: 40 }, (_, i) => ({ key: Buffer.from(`k${i}`), value: Buffer.alloc(20, i) })),
);

describe('Produce bodies', () => {
  it('round-trip requests and responses', () => {
    const req: ProduceRequest = {
      acks: -1,
      timeoutMs: 30_000,
      topics: [
        { topic: 'orders', partitions: [{ partition: 0, records: batch }] },
        { topic: 'audit', partitions: [{ partition: 3, records: batch.subarray(0, 100) }] },
      ],
    };
    expect(decodeProduceRequest(Buffer.concat(encodeProduceRequest(req)))).toEqual(req);
    const res = {
      errorCode: ErrorCode.NONE,
      topics: [
        {
          topic: 'orders',
          partitions: [
            {
              partition: 0,
              errorCode: ErrorCode.NONE,
              baseOffset: 120,
              logStartOffset: 0,
              errorMessage: null,
            },
            {
              partition: 1,
              errorCode: ErrorCode.NOT_LEADER_OR_FOLLOWER,
              baseOffset: -1,
              logStartOffset: -1,
              errorMessage: 'moved',
            },
          ],
        },
      ],
    };
    expect(decodeProduceResponse(Buffer.concat(encodeProduceResponse(res)))).toEqual(res);
  });

  it('rejects invalid acks and truncated bodies', () => {
    const body = Buffer.concat(
      encodeProduceRequest({
        acks: 1,
        timeoutMs: 1,
        topics: [{ topic: 't', partitions: [{ partition: 0, records: batch }] }],
      }),
    );
    const badAcks = Buffer.from(body);
    badAcks.writeInt16BE(2, 0);
    expect(() => decodeProduceRequest(badAcks)).toThrow(MalformedFrameError);
    expect(() => decodeProduceRequest(body.subarray(0, body.length - 1))).toThrow(MalformedFrameError);
  });
});

describe('Fetch bodies', () => {
  it('round-trip requests', () => {
    const req = {
      replicaId: -1,
      maxWaitMs: 500,
      minBytes: 1,
      maxBytes: 1 << 20,
      topics: [
        {
          topic: 'orders',
          partitions: [
            { partition: 2, currentLeaderEpoch: 4, fetchOffset: 9_000_000_000, partitionMaxBytes: 65536 },
          ],
        },
      ],
    };
    expect(decodeFetchRequest(Buffer.concat(encodeFetchRequest(req)))).toEqual(req);
  });

  it('carries record batches by reference instead of copying them', () => {
    const res: FetchResponse = {
      errorCode: ErrorCode.NONE,
      topics: [
        {
          topic: 'orders',
          partitions: [
            {
              partition: 0,
              errorCode: ErrorCode.NONE,
              highWatermark: 40,
              logStartOffset: 0,
              logEndOffset: 40,
              records: batch,
            },
            {
              partition: 1,
              errorCode: ErrorCode.OFFSET_OUT_OF_RANGE,
              highWatermark: 0,
              logStartOffset: 0,
              logEndOffset: 0,
              records: Buffer.alloc(0),
            },
          ],
        },
      ],
    };
    const parts = encodeFetchResponse(res);
    expect(parts).toContain(batch);
    expect(decodeFetchResponse(Buffer.concat(parts))).toEqual(res);
  });
});

describe('JSON control bodies', () => {
  it('validate with zod and fill defaults', () => {
    const body = encodeJson({ topics: [{ name: 'orders', partitions: 6, replicationFactor: 3 }] });
    expect(decodeJson(createTopicsRequestSchema, body, 'CreateTopics request')).toEqual({
      topics: [{ name: 'orders', partitions: 6, replicationFactor: 3, config: {} }],
      timeoutMs: 30_000,
    });
  });

  it('reject malformed JSON and schema violations with a readable message', () => {
    expect(() => decodeJson(createTopicsRequestSchema, Buffer.from('{oops'), 'CreateTopics request')).toThrow(
      MalformedFrameError,
    );
    expect(() =>
      decodeJson(
        createTopicsRequestSchema,
        encodeJson({ topics: [{ name: 'bad name', partitions: 0 }] }),
        'req',
      ),
    ).toThrow(/topics\.0\.name.*topics\.0\.partitions/);
    expect(() => decodeJson(metadataResponseSchema, encodeJson({ errorCode: 0 }), 'resp')).toThrow(
      /controllerId/,
    );
  });
});
