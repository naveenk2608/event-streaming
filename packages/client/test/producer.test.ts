import { describe, expect, it } from 'vitest';
import { createLogger, waitFor } from '@tributary/common';
import {
  ApiKey,
  Compression,
  decodeProduceRequest,
  decodeRecordBatchSync,
  encodeJson,
  encodeProduceResponse,
  ErrorCode,
  ProtocolError,
  readBatchHeader,
  type FrameBody,
  type MetadataResponse,
  type ProducePartitionResponse,
  type ProduceRequest,
  type RecordBatchHeader,
} from '@tributary/protocol';
import { ClusterClient, Producer, type RequestOptions } from '@tributary/client';

const logger = createLogger({ name: 'test', level: 'silent' });
const concat = (body: FrameBody): Buffer => (Buffer.isBuffer(body) ? body : Buffer.concat([...body]));

interface SentBatch {
  partition: number;
  header: RecordBatchHeader;
  values: string[];
  bytes: Buffer;
}
interface SentRequest {
  brokerId: number;
  acks: number;
  batches: SentBatch[];
  options: RequestOptions | undefined;
}
/** What the fake leader answers for one batch: an error code, or a promise of one (a held request). */
type Answer = ErrorCode | Promise<ErrorCode>;

/**
 * A ClusterClient standing in for the cluster: topic `t` has `leaders.length` partitions with the given
 * leaders. Produce requests are decoded and recorded, and each batch is answered by `answer` (default
 * NONE) with offsets from a per-partition counter.
 */
class FakeCluster extends ClusterClient {
  readonly requests: SentRequest[] = [];
  readonly logEnd = new Map<number, number>();
  producerIds = 0;
  refreshes = 0;
  answer: (batch: SentBatch, attempt: number) => Answer = () => ErrorCode.NONE;
  private readonly attempts = new Map<string, number>();
  private readonly fakeMeta: MetadataResponse;

  constructor(leaders: number[]) {
    super({ bootstrap: '127.0.0.1:1', logger });
    this.fakeMeta = {
      errorCode: ErrorCode.NONE,
      controllerId: 1,
      controllerEpoch: 1,
      brokers: [1, 2].map((brokerId) => ({ brokerId, host: '127.0.0.1', port: brokerId })),
      offlineBrokers: [],
      topics: [
        {
          name: 't',
          errorCode: ErrorCode.NONE,
          config: {},
          partitions: leaders.map((leader, partition) => ({
            partition,
            errorCode: ErrorCode.NONE,
            leader,
            leaderEpoch: 0,
            replicas: [leader],
            isr: [leader],
          })),
        },
      ],
    };
  }

  /** Batches sent to one partition, in order (each attempt counts). */
  sentTo(partition: number): SentBatch[] {
    return this.requests.flatMap((r) => r.batches.filter((b) => b.partition === partition));
  }

  override metadata(): Promise<MetadataResponse> {
    return Promise.resolve(this.fakeMeta);
  }

  override refreshMetadata(): Promise<MetadataResponse> {
    this.refreshes += 1;
    return Promise.resolve(this.fakeMeta);
  }

  override sendToController(apiKey: number): Promise<Buffer> {
    if (apiKey !== ApiKey.InitProducerId) return Promise.reject(new Error(`unexpected api ${apiKey}`));
    this.producerIds += 1;
    return Promise.resolve(
      encodeJson({ errorCode: ErrorCode.NONE, producerId: 1000 + this.producerIds, producerEpoch: 0 }),
    );
  }

  override async send(
    brokerId: number,
    apiKey: number,
    body: FrameBody,
    options?: RequestOptions,
  ): Promise<Buffer> {
    if (apiKey !== ApiKey.Produce) throw new Error(`unexpected api ${apiKey}`);
    const req: ProduceRequest = decodeProduceRequest(concat(body));
    const batches = req.topics.flatMap((t) =>
      t.partitions.map((p) => ({
        partition: p.partition,
        header: readBatchHeader(p.records),
        values: decodeRecordBatchSync(p.records).records.map((r) => r.value?.toString() ?? ''),
        bytes: Buffer.from(p.records),
      })),
    );
    this.requests.push({ brokerId, acks: req.acks, batches, options });
    const results = await Promise.all(
      batches.map(async (b): Promise<ProducePartitionResponse> => {
        const key = `${b.partition}:${b.header.baseSequence}:${b.values.join(',')}`;
        const attempt = this.attempts.get(key) ?? 0;
        this.attempts.set(key, attempt + 1);
        const errorCode = await this.answer(b, attempt);
        let baseOffset = -1;
        if (errorCode === ErrorCode.NONE) {
          baseOffset = this.logEnd.get(b.partition) ?? 0;
          this.logEnd.set(b.partition, baseOffset + b.header.recordCount);
        }
        return { partition: b.partition, errorCode, baseOffset, logStartOffset: 0, errorMessage: null };
      }),
    );
    if (options?.expectResponse === false) return Buffer.alloc(0);
    return concat(
      encodeProduceResponse({ errorCode: ErrorCode.NONE, topics: [{ topic: 't', partitions: results }] }),
    );
  }
}

/** A promise the test resolves later, for holding a request. */
function deferred<T>(): { promise: Promise<T>; resolve: (v: T) => void } {
  let resolve!: (v: T) => void;
  const promise = new Promise<T>((r) => (resolve = r));
  return { promise, resolve };
}

describe('Producer batching', () => {
  it('batches records sent within linger.ms, with one request per broker', async () => {
    const cluster = new FakeCluster([1, 1, 2, 2]);
    const producer = new Producer(cluster, { acks: 1, lingerMs: 50 });
    const sends = [];
    for (let i = 0; i < 8; i++) sends.push(producer.send({ topic: 't', partition: i % 4, value: `v${i}` }));
    const results = await Promise.all(sends);
    expect(cluster.requests.map((r) => r.brokerId).sort()).toEqual([1, 2]);
    for (const r of cluster.requests) expect(r.batches.map((b) => b.values.length)).toEqual([2, 2]);
    expect(results.map((r) => [r.partition, r.offset])).toEqual([
      [0, 0],
      [1, 0],
      [2, 0],
      [3, 0],
      [0, 1],
      [1, 1],
      [2, 1],
      [3, 1],
    ]);
    expect(producer.stats).toMatchObject({ requests: 2, batches: 4, records: 8, retries: 0 });
  });

  it('sends a full batch at once instead of waiting for linger.ms', async () => {
    const cluster = new FakeCluster([1]);
    // The 60-byte batch header plus two records of 21 + 100 bytes fill a 302-byte batch exactly.
    const producer = new Producer(cluster, { acks: 1, lingerMs: 60_000, batchSize: 302 });
    const value = 'x'.repeat(100);
    const first = await Promise.all([
      producer.send({ topic: 't', partition: 0, value }),
      producer.send({ topic: 't', partition: 0, value }),
    ]);
    expect(first.map((r) => r.offset)).toEqual([0, 1]);
    const third = producer.send({ topic: 't', partition: 0, value });
    await producer.flush(); // the third would otherwise wait the full minute
    expect((await third).offset).toBe(2);
    expect(cluster.sentTo(0).map((b) => b.values.length)).toEqual([2, 1]);
  });

  it('keeps keyless records on one partition until its batch is sent', async () => {
    const cluster = new FakeCluster([1, 1, 1]);
    const producer = new Producer(cluster, { acks: 1, lingerMs: 20 });
    const first = await Promise.all(
      Array.from({ length: 5 }, (_, i) => producer.send({ topic: 't', value: `a${i}` })),
    );
    expect(new Set(first.map((r) => r.partition)).size).toBe(1);
    const second = await Promise.all(
      Array.from({ length: 5 }, (_, i) => producer.send({ topic: 't', value: `b${i}` })),
    );
    expect(new Set(second.map((r) => r.partition)).size).toBe(1);
    expect(second[0]!.partition).not.toBe(first[0]!.partition);
  });

  it('makes send() wait while buffer.memory is used up', async () => {
    const cluster = new FakeCluster([1, 1]);
    const held = deferred<ErrorCode>();
    cluster.answer = (b) => (b.partition === 0 ? held.promise : ErrorCode.NONE);
    // Each record takes 21 + 40 bytes, so only one fits in 100 bytes.
    const producer = new Producer(cluster, { acks: 1, lingerMs: 0, bufferMemory: 100 });
    const value = 'y'.repeat(40);
    const first = producer.send({ topic: 't', partition: 0, value });
    await waitFor(() => cluster.requests.length === 1);
    const second = producer.send({ topic: 't', partition: 1, value });
    await waitFor(() => producer.blockedSends === 1);
    expect(producer.bufferedBytes).toBe(61);
    expect(cluster.requests).toHaveLength(1);

    held.resolve(ErrorCode.NONE);
    expect((await first).offset).toBe(0);
    expect(await second).toMatchObject({ partition: 1, offset: 0 });
    expect(producer.bufferedBytes).toBe(0);
  });

  it('fails at once for a partition the topic does not have, instead of retrying until the timeout', async () => {
    const producer = new Producer(new FakeCluster([1]), { acks: 1, deliveryTimeoutMs: 30_000 });
    const started = Date.now();
    const err = await producer.send({ topic: 't', partition: 5, value: 'x' }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ProtocolError);
    expect((err as ProtocolError).message).toContain('t has 1 partition; there is no partition 5');
    expect(Date.now() - started).toBeLessThan(2_000);
  });

  it('rejects a record larger than buffer.memory', async () => {
    const producer = new Producer(new FakeCluster([1]), { acks: 1, bufferMemory: 50 });
    await expect(producer.send({ topic: 't', value: 'z'.repeat(100) })).rejects.toThrow(
      /larger than buffer.memory/,
    );
  });

  it('compresses batches with gzip when asked', async () => {
    const cluster = new FakeCluster([1]);
    const producer = new Producer(cluster, { acks: 1, compression: 'gzip', lingerMs: 10 });
    await Promise.all(
      ['a', 'b', 'c'].map((value) => producer.send({ topic: 't', value: value.repeat(200) })),
    );
    const [batch] = cluster.sentTo(0);
    expect(batch!.header.compression).toBe(Compression.Gzip);
    expect(batch!.values).toEqual(['a', 'b', 'c'].map((v) => v.repeat(200)));
    expect(batch!.bytes.length).toBeLessThan(200);
  });

  it('resolves acks=0 sends with offset -1 without waiting for an answer', async () => {
    const cluster = new FakeCluster([1]);
    const producer = new Producer(cluster, { acks: 0 });
    expect(await producer.send({ topic: 't', value: 'fire' })).toEqual({
      topic: 't',
      partition: 0,
      offset: -1,
    });
    expect(cluster.requests[0]!.options?.expectResponse).toBe(false);
    expect(cluster.requests[0]!.acks).toBe(0);
  });
});

describe('Producer retries', () => {
  it('retries a retriable error, resending the same bytes', async () => {
    const cluster = new FakeCluster([1]);
    cluster.answer = (_b, attempt) => (attempt === 0 ? ErrorCode.NOT_LEADER_OR_FOLLOWER : ErrorCode.NONE);
    const producer = new Producer(cluster, { acks: 'all', retryBackoffMs: 10 });
    expect((await producer.send({ topic: 't', value: 'again' })).offset).toBe(0);
    const [first, second] = cluster.sentTo(0);
    expect(second!.bytes.equals(first!.bytes)).toBe(true);
    expect(producer.stats.retries).toBe(1);
    expect(cluster.refreshes).toBeGreaterThan(0);
  });

  it('keeps one batch in flight per partition, so a retry cannot reorder records', async () => {
    const cluster = new FakeCluster([1, 1]);
    const held = deferred<ErrorCode>();
    cluster.answer = (b, attempt) =>
      b.partition === 0 && attempt === 0 && b.values[0] === 'r1' ? held.promise : ErrorCode.NONE;
    const producer = new Producer(cluster, { acks: 'all', lingerMs: 0, retryBackoffMs: 10 });
    const r1 = producer.send({ topic: 't', partition: 0, value: 'r1' });
    await waitFor(() => cluster.sentTo(0).length === 1);
    const r2 = producer.send({ topic: 't', partition: 0, value: 'r2' });
    const r3 = producer.send({ topic: 't', partition: 0, value: 'r3' });
    const other = producer.send({ topic: 't', partition: 1, value: 'other' });
    expect((await other).offset).toBe(0); // partition 1 is not held up
    expect(cluster.sentTo(0)).toHaveLength(1); // r2 and r3 wait behind the batch in flight

    held.resolve(ErrorCode.REQUEST_TIMED_OUT);
    expect((await Promise.all([r1, r2, r3])).map((r) => r.offset)).toEqual([0, 1, 2]);
    expect(cluster.sentTo(0).map((b) => b.values)).toEqual([['r1'], ['r1'], ['r2', 'r3']]);
  });

  it('fails with the last error once delivery.timeout.ms runs out', async () => {
    const cluster = new FakeCluster([1]);
    cluster.answer = () => ErrorCode.NOT_ENOUGH_REPLICAS;
    const producer = new Producer(cluster, { acks: 'all', deliveryTimeoutMs: 300, retryBackoffMs: 20 });
    const err = await producer.send({ topic: 't', value: 'never' }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ProtocolError);
    expect((err as ProtocolError).code).toBe(ErrorCode.NOT_ENOUGH_REPLICAS);
    expect(producer.stats.retries).toBeGreaterThan(0);
    expect(producer.bufferedBytes).toBe(0);
  });

  it('does not retry an error that is not retriable', async () => {
    const cluster = new FakeCluster([1]);
    cluster.answer = () => ErrorCode.CORRUPT_MESSAGE;
    const producer = new Producer(cluster, { acks: 1 });
    await expect(producer.send({ topic: 't', value: 'bad' })).rejects.toMatchObject({
      code: ErrorCode.CORRUPT_MESSAGE,
    });
    expect(cluster.requests).toHaveLength(1);
  });
});

describe('Idempotent producer', () => {
  it('is on by default with acks=all: one producer id, sequences numbered per partition', async () => {
    const cluster = new FakeCluster([1, 2]);
    const producer = new Producer(cluster, { lingerMs: 10 });
    await Promise.all(['a', 'b', 'c'].map((value) => producer.send({ topic: 't', partition: 0, value })));
    await Promise.all([
      producer.send({ topic: 't', partition: 0, value: 'd' }),
      producer.send({ topic: 't', partition: 0, value: 'e' }),
      producer.send({ topic: 't', partition: 1, value: 'f' }),
    ]);
    expect(cluster.producerIds).toBe(1);
    const p0 = cluster.sentTo(0).map((b) => b.header);
    const p1 = cluster.sentTo(1).map((b) => b.header);
    expect(p0.map((h) => [h.producerId, h.producerEpoch, h.baseSequence])).toEqual([
      [1001, 0, 0],
      [1001, 0, 3],
    ]);
    expect(p1.map((h) => h.baseSequence)).toEqual([0]);
  });

  it('takes a new producer id after OUT_OF_ORDER_SEQUENCE and resends with fresh numbers', async () => {
    const cluster = new FakeCluster([1]);
    const producer = new Producer(cluster, { retryBackoffMs: 10 });
    await producer.send({ topic: 't', value: 'first' });
    // The broker has lost producer 1001's sequence; a new producer id starting at 0 is accepted.
    cluster.answer = (b) => (b.header.producerId === 1001 ? ErrorCode.OUT_OF_ORDER_SEQUENCE : ErrorCode.NONE);
    await producer.send({ topic: 't', value: 'second' });
    expect(cluster.sentTo(0).map((b) => [b.header.producerId, b.header.baseSequence])).toEqual([
      [1001, 0],
      [1001, 1],
      [1002, 0],
    ]);
    expect(producer.stats.producerIdResets).toBe(1);
  });

  it('takes a new producer id after a batch fails, since its sequence may or may not have landed', async () => {
    const cluster = new FakeCluster([1]);
    const producer = new Producer(cluster, { deliveryTimeoutMs: 200, retryBackoffMs: 20 });
    cluster.answer = () => ErrorCode.NOT_ENOUGH_REPLICAS;
    await expect(producer.send({ topic: 't', value: 'lost' })).rejects.toBeInstanceOf(ProtocolError);
    cluster.answer = () => ErrorCode.NONE;
    await producer.send({ topic: 't', value: 'next' });
    expect(cluster.sentTo(0).at(-1)!.header).toMatchObject({ producerId: 1002, baseSequence: 0 });
  });

  it('is off with acks=1, and refuses to be turned on without acks=all', async () => {
    const cluster = new FakeCluster([1]);
    await new Producer(cluster, { acks: 1 }).send({ topic: 't', value: 'plain' });
    expect(cluster.sentTo(0)[0]!.header).toMatchObject({ producerId: -1, baseSequence: -1 });
    expect(cluster.producerIds).toBe(0);
    expect(() => new Producer(cluster, { acks: 1, idempotent: true })).toThrow(/needs acks=all/);
  });
});
