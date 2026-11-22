import fc from 'fast-check';
import { describe, expect, it } from 'vitest';
import {
  ApiKey,
  apiKeyName,
  decodeRequestFrame,
  decodeResponseFrame,
  encodeRequestFrame,
  encodeResponseFrame,
  ErrorCode,
  errorCodeName,
  FrameReader,
  FrameTooLargeError,
  isBinaryApi,
  isRetriable,
  MalformedFrameError,
  ProtocolError,
} from '@tributary/protocol';

describe('frames', () => {
  it('lays out a request exactly as the plan says', () => {
    const frame = Buffer.concat(
      encodeRequestFrame(
        { apiKey: ApiKey.Fetch, apiVersion: 0, correlationId: 77, clientId: 'cli' },
        Buffer.from([9, 9]),
      ),
    );
    expect([...frame]).toEqual([
      ...[0, 0, 0, 15], // size: bytes after itself (2+2+4+2+3 header, 2 body)
      ...[0, 1], // apiKey
      ...[0, 0], // apiVersion
      ...[0, 0, 0, 77], // correlationId
      ...[0, 3], // clientIdLength
      ...Buffer.from('cli'),
      ...[9, 9], // body
    ]);
  });

  it('lays out a response as size, correlationId, body', () => {
    const frame = Buffer.concat(encodeResponseFrame(5, [Buffer.from([1]), Buffer.from([2, 3])]));
    expect([...frame]).toEqual([0, 0, 0, 7, 0, 0, 0, 5, 1, 2, 3]);
  });

  it('round-trips requests and responses split into arbitrary chunks', () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            apiKey: fc.integer({ min: 0, max: 16 }),
            correlationId: fc.integer({ min: 0, max: 2 ** 31 - 1 }),
            clientId: fc.string({ maxLength: 20 }),
            body: fc.uint8Array({ maxLength: 300 }),
          }),
          { minLength: 1, maxLength: 10 },
        ),
        fc.array(fc.integer({ min: 1, max: 50 }), { minLength: 1, maxLength: 20 }),
        (requests, cuts) => {
          const stream = Buffer.concat(
            requests.flatMap((r) =>
              encodeRequestFrame({ ...r, apiVersion: 0 }, Buffer.from(r.body)).map((b) => Buffer.from(b)),
            ),
          );
          const reader = new FrameReader();
          const frames: Buffer[] = [];
          let pos = 0;
          let i = 0;
          while (pos < stream.length) {
            const n = cuts[i++ % cuts.length] as number;
            frames.push(...reader.push(stream.subarray(pos, pos + n)));
            pos += n;
          }
          expect(reader.bufferedBytes).toBe(0);
          expect(frames.map(decodeRequestFrame)).toEqual(
            requests.map((r) => ({ ...r, apiVersion: 0, body: Buffer.from(r.body) })),
          );
        },
      ),
      { numRuns: 300 },
    );
    const resp = decodeResponseFrame(Buffer.concat(encodeResponseFrame(9, Buffer.from('ok'))).subarray(4));
    expect(resp).toEqual({ correlationId: 9, body: Buffer.from('ok') });
  });

  it('rejects frames over socket.request.max.bytes before buffering them', () => {
    const reader = new FrameReader(1024);
    const header = Buffer.alloc(4);
    header.writeInt32BE(1025);
    expect(() => reader.push(header)).toThrow(FrameTooLargeError);
    const negative = Buffer.alloc(4);
    negative.writeInt32BE(-1);
    expect(() => new FrameReader().push(negative)).toThrow(FrameTooLargeError);
  });

  it('rejects malformed request headers', () => {
    expect(() => decodeRequestFrame(Buffer.alloc(5))).toThrow(MalformedFrameError);
    const bad = Buffer.alloc(12);
    bad.writeInt16BE(50, 8);
    expect(() => decodeRequestFrame(bad)).toThrow(MalformedFrameError);
  });
});

describe('API keys and error codes', () => {
  it('numbers the APIs as in the plan, with binary bodies only for Produce and Fetch', () => {
    expect(ApiKey.Produce).toBe(0);
    expect(ApiKey.InitProducerId).toBe(16);
    expect(apiKeyName(12)).toBe('LeaderAndIsr');
    expect(isBinaryApi(ApiKey.Produce) && isBinaryApi(ApiKey.Fetch)).toBe(true);
    expect(isBinaryApi(ApiKey.Metadata)).toBe(false);
  });

  it('marks retriable codes as in the plan', () => {
    const retriable = Object.values(ErrorCode).filter(isRetriable).map(errorCodeName);
    expect(retriable).toEqual([
      'UNKNOWN_TOPIC_OR_PARTITION',
      'NOT_LEADER_OR_FOLLOWER',
      'NOT_ENOUGH_REPLICAS',
      'REQUEST_TIMED_OUT',
      'NOT_CONTROLLER',
      'FENCED_LEADER_EPOCH',
      'NOT_COORDINATOR',
    ]);
    const err = new ProtocolError(ErrorCode.NOT_ENOUGH_REPLICAS, 'isr=1');
    expect(err.message).toBe('NOT_ENOUGH_REPLICAS: isr=1');
    expect(err.retriable).toBe(true);
  });
});
