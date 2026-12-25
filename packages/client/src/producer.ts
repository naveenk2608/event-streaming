import { delay } from '@tributary/common';
import {
  ApiKey,
  BATCH_HEADER_SIZE,
  Compression,
  decodeJson,
  decodeProduceResponse,
  encodeJson,
  encodeProduceRequest,
  encodeRecordBatch,
  ErrorCode,
  initProducerIdResponseSchema,
  ProtocolError,
  type Acks,
  type MetadataResponse,
  type ProducedRecord,
  type RecordHeader,
} from '@tributary/protocol';
import { ClusterClient, type ClusterClientOptions } from './cluster.js';
import { ConnectionClosedError } from './connection.js';
import { partitionForKey } from './partitioner.js';

export interface ProducerOptions {
  /** 0, 1 or 'all'. Default 'all'. */
  acks?: 0 | 1 | 'all';
  /** How long the leader may wait for replicas on acks=all. Default 30 000 ms. */
  timeoutMs?: number;
  /** delivery.timeout.ms: a record fails if it is not acknowledged this long after send(). Default 120 000 ms. */
  deliveryTimeoutMs?: number;
  /** linger.ms: how long a batch waits for more records before it is sent. Default 5. */
  lingerMs?: number;
  /** batch.size: a batch is sent as soon as it holds this many bytes. Default 16 384. */
  batchSize?: number;
  /** buffer.memory: send() waits while this many bytes of records are unacknowledged. Default 32 MiB. */
  bufferMemory?: number;
  /** Compression of each batch's records. Default 'none'. */
  compression?: 'none' | 'gzip';
  /**
   * Idempotent producer: a producer id from InitProducerId and per-partition sequence numbers, so retries
   * never duplicate a record. Default true when acks is 'all' (it requires acks=all).
   */
  idempotent?: boolean;
  /** max.in.flight.requests.per.connection: Produce requests outstanding per broker. Default 5. */
  maxInFlightRequestsPerConnection?: number;
  /** retry.backoff.ms: the first retry waits this long, doubling up to 1 s. Default 100. */
  retryBackoffMs?: number;
}

export interface ProducerRecord {
  topic: string;
  key?: Buffer | string | null;
  value: Buffer | string | null;
  headers?: Record<string, Buffer | string | null>;
  /** Overrides the partitioner. */
  partition?: number;
  timestamp?: number;
}

export interface RecordMetadata {
  topic: string;
  partition: number;
  /** −1 with acks=0, where the broker does not answer. */
  offset: number;
}

/** Counters for tests and benchmarks. */
export interface ProducerStats {
  /** Produce requests sent (each carries every ready batch for one broker). */
  requests: number;
  /** Batches sent, counting each attempt. */
  batches: number;
  /** Records acknowledged. */
  records: number;
  /** Batch attempts that failed with a retriable error and were tried again. */
  retries: number;
  /** Times the idempotent producer took a new producer id. */
  producerIdResets: number;
}

const toBuffer = (v: Buffer | string | null | undefined): Buffer | null =>
  v === null || v === undefined ? null : Buffer.isBuffer(v) ? v : Buffer.from(v, 'utf8');

export const acksToWire = (acks: 0 | 1 | 'all'): Acks => (acks === 'all' ? -1 : acks);

const isRetriable = (err: unknown): boolean =>
  (err instanceof ProtocolError && err.retriable) || err instanceof ConnectionClosedError;

/** A record's share of a batch and of buffer.memory: its bytes plus the per-record overhead. */
function recordBytes(r: ProducedRecord): number {
  let n = 21 + (r.key?.length ?? 0) + (r.value?.length ?? 0);
  for (const h of r.headers ?? []) n += 2 + Buffer.byteLength(h.key) + (h.value?.length ?? 0);
  return n;
}

interface PendingRecord {
  record: ProducedRecord;
  bytes: number;
  resolve: (metadata: RecordMetadata) => void;
  reject: (err: unknown) => void;
}

class Batch {
  readonly records: PendingRecord[] = [];
  bytes = BATCH_HEADER_SIZE;
  /** Full, sent, or followed by a newer batch: takes no more records and does not wait for linger.ms. */
  sealed = false;
  attempts = 0;
  retryAt = 0;
  lastError: unknown;
  /** The bytes on the wire, fixed at the first attempt so a retry resends the same sequence numbers. */
  encoded: Buffer | undefined;
  producerId = -1;
  readonly done: Promise<void>;
  settle!: () => void;

  constructor(
    readonly topic: string,
    readonly partition: number,
    readonly createdAt: number,
  ) {
    this.done = new Promise((resolve) => (this.settle = resolve));
  }
}

class PartitionQueue {
  readonly batches: Batch[] = [];
  /** At most one batch per partition is in flight, so retries can never reorder records. */
  inFlight = false;
  nextSequence = 0;
  /** The producer id generation `nextSequence` belongs to; a new producer id restarts at 0. */
  sequenceGeneration = -1;

  constructor(
    readonly topic: string,
    readonly partition: number,
  ) {}
}

/**
 * The batching producer (docs/PLAN.md, "Producer"). send() picks a partition and appends the record to that
 * partition's open batch; a batch goes out when it reaches batch.size or has waited linger.ms, and one
 * Produce request carries every ready batch for partitions led by the same broker. Retriable errors are
 * retried until delivery.timeout.ms. Each partition has at most one batch in flight (ADR 0005), so records
 * keep their order through retries; with idempotence the broker also drops resent duplicates.
 *
 * Keyed records use murmur2(key) modulo the partition count. Keyless records stick to one partition until
 * its batch is sent, which keeps batches full.
 */
export class Producer {
  readonly cluster: ClusterClient;
  readonly stats: ProducerStats = { requests: 0, batches: 0, records: 0, retries: 0, producerIdResets: 0 };
  private readonly ownsCluster: boolean;
  private readonly acks: Acks;
  private readonly timeoutMs: number;
  private readonly deliveryTimeoutMs: number;
  private readonly lingerMs: number;
  private readonly batchSize: number;
  private readonly bufferMemory: number;
  private readonly compression: Compression;
  private readonly idempotent: boolean;
  private readonly maxInFlight: number;
  private readonly retryBackoffMs: number;

  private readonly queues = new Map<string, PartitionQueue>();
  private readonly sticky = new Map<string, number>();
  private roundRobin = 0;
  private bufferedBytesValue = 0;
  private memoryWaiters: (() => void)[] = [];
  /** send() calls still picking a partition or waiting for memory. */
  private readonly admitting = new Set<Promise<unknown>>();
  private readonly inFlightPerBroker = new Map<number, number>();
  private drainTimer: NodeJS.Timeout | undefined;
  private drainAt = Infinity;
  private draining = false;
  private drainAgain = false;
  private flushing = 0;
  private closed = false;
  private lastMetadataRefresh = 0;

  private producerId = -1;
  private producerEpoch = -1;
  private producerIdGeneration = 0;
  private producerIdRequest: Promise<void> | undefined;
  private producerIdError: unknown;

  constructor(cluster: ClusterClient | ClusterClientOptions, options: ProducerOptions = {}) {
    this.ownsCluster = !(cluster instanceof ClusterClient);
    this.cluster = cluster instanceof ClusterClient ? cluster : new ClusterClient(cluster);
    const acks = options.acks ?? 'all';
    if (options.idempotent === true && acks !== 'all') {
      throw new Error('The idempotent producer needs acks=all');
    }
    this.acks = acksToWire(acks);
    this.idempotent = options.idempotent ?? acks === 'all';
    this.timeoutMs = options.timeoutMs ?? 30_000;
    this.deliveryTimeoutMs = options.deliveryTimeoutMs ?? 120_000;
    this.lingerMs = options.lingerMs ?? 5;
    this.batchSize = options.batchSize ?? 16_384;
    this.bufferMemory = options.bufferMemory ?? 32 * 1024 * 1024;
    this.compression = options.compression === 'gzip' ? Compression.Gzip : Compression.None;
    this.maxInFlight = Math.max(1, options.maxInFlightRequestsPerConnection ?? 5);
    this.retryBackoffMs = options.retryBackoffMs ?? 100;
  }

  /**
   * Queues one record and resolves with its offset once the broker acknowledges its batch. Waits while
   * buffer.memory is used up. Rejects with the last error if the record is not acknowledged within
   * delivery.timeout.ms.
   */
  async send(record: ProducerRecord): Promise<RecordMetadata> {
    if (this.closed) throw new Error('The producer is closed');
    // Until the record is in a batch, flush() waits for this admission instead of missing the record.
    const admission = this.admit(record);
    this.admitting.add(admission);
    let admitted: { partition: number; pending: Omit<PendingRecord, 'resolve' | 'reject'> };
    try {
      admitted = await admission;
    } finally {
      this.admitting.delete(admission);
    }
    return new Promise<RecordMetadata>((resolve, reject) => {
      this.enqueue(record.topic, admitted.partition, { ...admitted.pending, resolve, reject });
    });
  }

  /** Picks the partition and reserves buffer.memory for a record (waiting while it is used up). */
  private async admit(
    record: ProducerRecord,
  ): Promise<{ partition: number; pending: Omit<PendingRecord, 'resolve' | 'reject'> }> {
    const deadline = Date.now() + this.deliveryTimeoutMs;
    const partition = await this.choosePartition(record, deadline);
    const produced: ProducedRecord = {
      key: toBuffer(record.key),
      value: toBuffer(record.value),
      headers: Object.entries(record.headers ?? {}).map(([key, v]): RecordHeader => ({
        key,
        value: toBuffer(v),
      })),
      timestamp: record.timestamp ?? Date.now(),
    };
    const bytes = recordBytes(produced);
    if (bytes > this.bufferMemory) {
      throw new RangeError(
        `A ${bytes}-byte record is larger than buffer.memory (${this.bufferMemory} bytes)`,
      );
    }
    await this.reserveMemory(bytes);
    return { partition, pending: { record: produced, bytes } };
  }

  /** Bytes of records sent but not yet acknowledged or failed (counted against buffer.memory). */
  get bufferedBytes(): number {
    return this.bufferedBytesValue;
  }

  /** send() calls waiting for buffer.memory to free up. */
  get blockedSends(): number {
    return this.memoryWaiters.length;
  }

  /** Sends every buffered record now and waits until each has been acknowledged or has failed. */
  async flush(): Promise<void> {
    this.flushing += 1;
    try {
      // Send what is buffered at once (which also frees memory for sends waiting on it), let sends already
      // under way reach their batches, then wait for every batch.
      this.scheduleDrain(0);
      await Promise.allSettled([...this.admitting]);
      const batches = [...this.queues.values()].flatMap((q) => q.batches);
      if (batches.length === 0) return;
      this.scheduleDrain(0);
      await Promise.all(batches.map((b) => b.done));
    } finally {
      this.flushing -= 1;
    }
  }

  /** Flushes, then closes the connections it owns. */
  async close(): Promise<void> {
    this.closed = true;
    await this.flush();
    if (this.drainTimer) clearTimeout(this.drainTimer);
    this.drainTimer = undefined;
    if (this.ownsCluster) await this.cluster.close();
  }

  // ---- partitioning and buffering ------------------------------------------------------------------

  private async choosePartition(record: ProducerRecord, deadline: number): Promise<number> {
    for (let attempt = 0; ; attempt++) {
      try {
        const topic = await this.cluster.topic(record.topic);
        const count = topic.partitions.length;
        if (record.partition !== undefined) {
          if (!topic.partitions.some((p) => p.partition === record.partition)) {
            // Fresh metadata that still lacks the partition will not change by waiting: topics never gain
            // partitions here, so fail now instead of retrying until the delivery timeout.
            throw new ProtocolError(
              attempt > 0 ? ErrorCode.INVALID_REQUEST : ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
              `${record.topic} has ${count} partition${count === 1 ? '' : 's'}; there is no partition ${record.partition}`,
            );
          }
          return record.partition;
        }
        const key = toBuffer(record.key);
        if (key !== null) return partitionForKey(key, count);
        let p = this.sticky.get(record.topic);
        if (p === undefined || p >= count) {
          p = this.roundRobin++ % count;
          this.sticky.set(record.topic, p);
        }
        return p;
      } catch (err) {
        const backoff = Math.min(this.retryBackoffMs * 2 ** attempt, 1_000);
        if (!isRetriable(err) || Date.now() + backoff > deadline) throw err;
        await this.cluster.refreshMetadata().catch(() => undefined);
        await delay(backoff);
      }
    }
  }

  private async reserveMemory(bytes: number): Promise<void> {
    while (this.bufferedBytesValue + bytes > this.bufferMemory) {
      await new Promise<void>((resolve) => this.memoryWaiters.push(resolve));
    }
    this.bufferedBytesValue += bytes;
  }

  private releaseMemory(bytes: number): void {
    this.bufferedBytesValue -= bytes;
    for (const wake of this.memoryWaiters.splice(0)) wake();
  }

  private queue(topic: string, partition: number): PartitionQueue {
    const key = `${topic}\u0000${partition}`;
    let q = this.queues.get(key);
    if (!q) {
      q = new PartitionQueue(topic, partition);
      this.queues.set(key, q);
    }
    return q;
  }

  private enqueue(topic: string, partition: number, pending: PendingRecord): void {
    const q = this.queue(topic, partition);
    let batch = q.batches[q.batches.length - 1];
    if (!batch || batch.sealed || batch.bytes + pending.bytes > this.batchSize) {
      if (batch) batch.sealed = true;
      batch = new Batch(topic, partition, Date.now());
      q.batches.push(batch);
    }
    batch.records.push(pending);
    batch.bytes += pending.bytes;
    if (batch.bytes >= this.batchSize) {
      batch.sealed = true;
      this.unstick(topic, partition);
    }
    this.scheduleDrain(batch.sealed || this.flushing > 0 ? 0 : this.lingerMs);
  }

  /** Keyless records move on to another partition once the sticky partition's batch is full or sent. */
  private unstick(topic: string, partition: number): void {
    if (this.sticky.get(topic) === partition) this.sticky.delete(topic);
  }

  // ---- sending -------------------------------------------------------------------------------------

  private scheduleDrain(delayMs: number): void {
    const at = Date.now() + Math.max(0, delayMs);
    if (this.drainTimer && this.drainAt <= at) return;
    if (this.drainTimer) clearTimeout(this.drainTimer);
    this.drainAt = at;
    this.drainTimer = setTimeout(
      () => {
        this.drainTimer = undefined;
        this.drainAt = Infinity;
        void this.drain();
      },
      Math.max(0, delayMs),
    );
  }

  private async drain(): Promise<void> {
    if (this.draining) {
      this.drainAgain = true;
      return;
    }
    this.draining = true;
    try {
      do {
        this.drainAgain = false;
        await this.drainOnce();
      } while (this.drainAgain);
    } finally {
      this.draining = false;
    }
  }

  private hasPending(): boolean {
    for (const q of this.queues.values()) if (q.batches.length > 0) return true;
    return false;
  }

  /** One pass: fail expired batches, then send every ready batch, one request per leader. */
  private async drainOnce(): Promise<void> {
    const now = Date.now();
    let nextWake = this.expireBatches(now);
    if (this.idempotent && this.producerId < 0) {
      if (this.hasPending()) {
        void this.ensureProducerId().then(() => this.scheduleDrain(0));
      }
      if (nextWake < Infinity) this.scheduleDrain(nextWake - now);
      return;
    }
    let meta: MetadataResponse | undefined;
    try {
      meta = await this.cluster.metadata();
    } catch (err) {
      meta = undefined;
      this.producerIdError ??= err;
    }
    const ready = new Map<number, Batch[]>();
    let needMetadata = false;
    for (const q of this.queues.values()) {
      const batch = q.batches[0];
      if (!batch || q.inFlight) continue;
      const lingerDone =
        batch.sealed || this.flushing > 0 || this.closed ? 0 : batch.createdAt + this.lingerMs;
      const due = Math.max(batch.retryAt, lingerDone);
      if (due > now) {
        nextWake = Math.min(nextWake, due);
        continue;
      }
      const leader = meta?.topics
        .find((t) => t.name === q.topic)
        ?.partitions.find((p) => p.partition === q.partition)?.leader;
      if (leader === undefined || leader < 0) {
        batch.lastError ??= new ProtocolError(
          ErrorCode.NOT_LEADER_OR_FOLLOWER,
          `${q.topic}-${q.partition} has no leader`,
        );
        needMetadata = true;
        nextWake = Math.min(nextWake, now + this.retryBackoffMs);
        continue;
      }
      const list = ready.get(leader) ?? [];
      list.push(batch);
      ready.set(leader, list);
    }
    for (const [leader, batches] of ready) {
      const inFlight = this.inFlightPerBroker.get(leader) ?? 0;
      if (inFlight >= this.maxInFlight) continue; // a response will wake the sender
      this.inFlightPerBroker.set(leader, inFlight + 1);
      for (const b of batches) {
        this.queue(b.topic, b.partition).inFlight = true;
        b.sealed = true;
        this.unstick(b.topic, b.partition);
      }
      void this.sendBatches(leader, batches);
    }
    if (needMetadata) this.refreshMetadataSoon();
    if (nextWake < Infinity) this.scheduleDrain(nextWake - now);
  }

  /** Fails queued batches past delivery.timeout.ms; returns when the next one would expire. */
  private expireBatches(now: number): number {
    let next = Infinity;
    for (const q of this.queues.values()) {
      for (let i = q.inFlight ? 1 : 0; i < q.batches.length;) {
        const b = q.batches[i] as Batch;
        const expiresAt = b.createdAt + this.deliveryTimeoutMs;
        if (expiresAt > now) {
          next = Math.min(next, expiresAt);
          i += 1;
          continue;
        }
        q.batches.splice(i, 1);
        const error =
          b.lastError ??
          (this.idempotent && this.producerId < 0 ? this.producerIdError : undefined) ??
          new ProtocolError(
            ErrorCode.REQUEST_TIMED_OUT,
            `${b.topic}-${b.partition}: delivery.timeout.ms expired`,
          );
        this.fail(b, error);
      }
    }
    return next;
  }

  private refreshMetadataSoon(): void {
    const now = Date.now();
    if (now - this.lastMetadataRefresh < this.retryBackoffMs) return;
    this.lastMetadataRefresh = now;
    void this.cluster
      .refreshMetadata()
      .catch(() => undefined)
      .then(() => this.scheduleDrain(0));
  }

  /** Assigns the batch its producer id and sequence (idempotent producer) and encodes it, once. */
  private async encode(b: Batch): Promise<Buffer> {
    if (b.encoded) return b.encoded;
    let producerEpoch = -1;
    let baseSequence = -1;
    if (this.idempotent) {
      const q = this.queue(b.topic, b.partition);
      if (q.sequenceGeneration !== this.producerIdGeneration) {
        q.sequenceGeneration = this.producerIdGeneration;
        q.nextSequence = 0;
      }
      b.producerId = this.producerId;
      producerEpoch = this.producerEpoch;
      baseSequence = q.nextSequence;
      q.nextSequence = (q.nextSequence + b.records.length) % 2 ** 31;
    }
    b.encoded = await encodeRecordBatch(
      b.records.map((r) => r.record),
      { compression: this.compression, producerId: b.producerId, producerEpoch, baseSequence },
    );
    return b.encoded;
  }

  private async sendBatches(leader: number, batches: Batch[]): Promise<void> {
    const outcome = new Map<Batch, { errorCode: number; baseOffset: number; error?: unknown }>();
    try {
      const byTopic = new Map<string, { partition: number; records: Buffer }[]>();
      for (const b of batches) {
        const list = byTopic.get(b.topic) ?? [];
        list.push({ partition: b.partition, records: await this.encode(b) });
        byTopic.set(b.topic, list);
      }
      const body = encodeProduceRequest({
        acks: this.acks,
        timeoutMs: this.timeoutMs,
        topics: [...byTopic].map(([topic, partitions]) => ({ topic, partitions })),
      });
      this.stats.requests += 1;
      this.stats.batches += batches.length;
      const response = await this.cluster.send(leader, ApiKey.Produce, body, {
        expectResponse: this.acks !== 0,
        timeoutMs: this.timeoutMs + 5_000,
      });
      if (this.acks === 0) {
        for (const b of batches) outcome.set(b, { errorCode: ErrorCode.NONE, baseOffset: -1 });
      } else {
        const res = decodeProduceResponse(response);
        for (const b of batches) {
          const r = res.topics
            .find((t) => t.topic === b.topic)
            ?.partitions.find((p) => p.partition === b.partition);
          const errorCode =
            r?.errorCode ?? (res.errorCode !== ErrorCode.NONE ? res.errorCode : ErrorCode.INVALID_REQUEST);
          outcome.set(b, {
            errorCode,
            baseOffset: r?.baseOffset ?? -1,
            error:
              errorCode === ErrorCode.NONE
                ? undefined
                : new ProtocolError(errorCode as ErrorCode, r?.errorMessage ?? `${b.topic}-${b.partition}`),
          });
        }
      }
    } catch (err) {
      for (const b of batches) {
        if (!outcome.has(b)) outcome.set(b, { errorCode: -1, baseOffset: -1, error: err });
      }
    } finally {
      this.inFlightPerBroker.set(leader, (this.inFlightPerBroker.get(leader) ?? 1) - 1);
    }
    for (const [b, o] of outcome) this.onBatchResult(b, o.errorCode, o.baseOffset, o.error);
    this.scheduleDrain(0);
  }

  private onBatchResult(b: Batch, errorCode: number, baseOffset: number, error: unknown): void {
    const q = this.queue(b.topic, b.partition);
    q.inFlight = false;
    if (errorCode === ErrorCode.NONE) {
      q.batches.shift();
      this.complete(b, baseOffset);
      return;
    }
    const outOfOrder = errorCode === ErrorCode.OUT_OF_ORDER_SEQUENCE && this.idempotent;
    if (outOfOrder) {
      // The broker lost this producer's sequence (its batches were truncated away): start again under a
      // new producer id, and resend this batch with fresh numbers.
      this.resetProducerId(b);
      b.encoded = undefined;
    }
    b.attempts += 1;
    b.lastError = error;
    const backoff = Math.min(this.retryBackoffMs * 2 ** (b.attempts - 1), 1_000);
    if ((outOfOrder || isRetriable(error)) && Date.now() + backoff < b.createdAt + this.deliveryTimeoutMs) {
      b.retryAt = Date.now() + backoff;
      this.stats.retries += 1;
      this.refreshMetadataSoon();
      return;
    }
    q.batches.shift();
    this.fail(b, error);
  }

  private complete(b: Batch, baseOffset: number): void {
    b.records.forEach((r, i) => {
      r.resolve({ topic: b.topic, partition: b.partition, offset: baseOffset < 0 ? -1 : baseOffset + i });
    });
    this.stats.records += b.records.length;
    this.releaseMemory(b.records.reduce((n, r) => n + r.bytes, 0));
    b.settle();
  }

  private fail(b: Batch, error: unknown): void {
    // Whether a failed batch reached the log is unknown, so its partition's sequence is too.
    if (b.encoded) this.resetProducerId(b);
    for (const r of b.records) r.reject(error);
    this.releaseMemory(b.records.reduce((n, r) => n + r.bytes, 0));
    b.settle();
  }

  // ---- idempotence ---------------------------------------------------------------------------------

  /** Takes a new producer id before the next batch, unless that already happened since `b` was encoded. */
  private resetProducerId(b: Batch): void {
    if (!this.idempotent || b.producerId !== this.producerId || this.producerId < 0) return;
    this.producerId = -1;
    this.producerEpoch = -1;
    this.producerIdGeneration += 1;
    this.stats.producerIdResets += 1;
  }

  private ensureProducerId(): Promise<void> {
    this.producerIdRequest ??= (async () => {
      for (let attempt = 0; this.producerId < 0 && this.hasPending(); attempt++) {
        try {
          const res = decodeJson(
            initProducerIdResponseSchema,
            await this.cluster.sendToController(
              ApiKey.InitProducerId,
              encodeJson({ transactionalId: null }),
              {
                timeoutMs: 10_000,
              },
            ),
            'InitProducerId response',
          );
          if (res.errorCode === ErrorCode.NONE) {
            this.producerId = res.producerId;
            this.producerEpoch = res.producerEpoch;
            this.producerIdError = undefined;
            return;
          }
          this.producerIdError = new ProtocolError(res.errorCode as ErrorCode, 'InitProducerId');
        } catch (err) {
          this.producerIdError = err;
        }
        await this.cluster.refreshMetadata().catch(() => undefined);
        await delay(Math.min(this.retryBackoffMs * 2 ** attempt, 1_000));
      }
    })().finally(() => {
      this.producerIdRequest = undefined;
    });
    return this.producerIdRequest;
  }
}
