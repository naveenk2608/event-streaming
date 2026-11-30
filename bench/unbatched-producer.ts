import { delay } from '@tributary/common';
import {
  acksToWire,
  type ClusterClient,
  ConnectionClosedError,
  partitionForKey,
  type ProducerRecord,
  type RecordMetadata,
} from '@tributary/client';
import {
  ApiKey,
  decodeProduceResponse,
  encodeProduceRequest,
  encodeRecordBatchSync,
  ErrorCode,
  ProtocolError,
  type Acks,
  type RecordHeader,
} from '@tributary/protocol';

const toBuffer = (v: Buffer | string | null | undefined): Buffer | null =>
  v === null || v === undefined ? null : Buffer.isBuffer(v) ? v : Buffer.from(v, 'utf8');

/**
 * The benchmark baseline: the producer as it stood before Phase 6 (the Phase 2 producer plus the leader
 * routing and retries of Phases 3 and 4). Every record goes out as its own one-record batch in its own
 * Produce request. Kept here, not in the client, only so the batching producer can be measured against it.
 */
export class UnbatchedProducer {
  /** Produce requests sent: one per record and attempt. */
  requests = 0;
  private readonly acks: Acks;
  private readonly timeoutMs: number;
  private readonly deliveryTimeoutMs: number;
  private roundRobin = 0;

  constructor(
    readonly cluster: ClusterClient,
    options: { acks?: 0 | 1 | 'all'; timeoutMs?: number; deliveryTimeoutMs?: number } = {},
  ) {
    this.acks = acksToWire(options.acks ?? 'all');
    this.timeoutMs = options.timeoutMs ?? 30_000;
    this.deliveryTimeoutMs = options.deliveryTimeoutMs ?? 120_000;
  }

  async send(record: ProducerRecord): Promise<RecordMetadata> {
    const deadline = Date.now() + this.deliveryTimeoutMs;
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.sendOnce(record);
      } catch (err) {
        const retriable =
          (err instanceof ProtocolError && err.retriable) || err instanceof ConnectionClosedError;
        const backoff = Math.min(100 * 2 ** attempt, 1_000);
        if (!retriable || Date.now() + backoff > deadline) throw err;
        await this.cluster.refreshMetadata().catch(() => undefined);
        await delay(backoff);
      }
    }
  }

  private async sendOnce(record: ProducerRecord): Promise<RecordMetadata> {
    const topic = await this.cluster.topic(record.topic);
    const key = toBuffer(record.key);
    const partition =
      record.partition ??
      (key !== null
        ? partitionForKey(key, topic.partitions.length)
        : this.roundRobin++ % topic.partitions.length);
    const meta = topic.partitions.find((p) => p.partition === partition);
    if (!meta) throw new ProtocolError(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, `${record.topic}-${partition}`);
    if (meta.leader < 0)
      throw new ProtocolError(ErrorCode.NOT_LEADER_OR_FOLLOWER, `${record.topic}-${partition}`);
    const headers: RecordHeader[] = Object.entries(record.headers ?? {}).map(([k, v]) => ({
      key: k,
      value: toBuffer(v),
    }));
    const batch = encodeRecordBatchSync([
      { key, value: toBuffer(record.value), headers, timestamp: record.timestamp },
    ]);
    const body = encodeProduceRequest({
      acks: this.acks,
      timeoutMs: this.timeoutMs,
      topics: [{ topic: record.topic, partitions: [{ partition, records: batch }] }],
    });
    this.requests += 1;
    const response = await this.cluster.send(meta.leader, ApiKey.Produce, body, {
      expectResponse: this.acks !== 0,
      timeoutMs: this.timeoutMs + 5_000,
    });
    if (this.acks === 0) return { topic: record.topic, partition, offset: -1 };
    const res = decodeProduceResponse(response);
    const result = res.topics[0]?.partitions[0];
    const code = result?.errorCode ?? res.errorCode;
    if (code !== ErrorCode.NONE || !result) {
      throw new ProtocolError(code, result?.errorMessage ?? `${record.topic}-${partition}`);
    }
    return { topic: record.topic, partition, offset: result.baseOffset };
  }
}
