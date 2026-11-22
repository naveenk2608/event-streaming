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
import { ClusterClient, type ClusterClientOptions } from './cluster.js';
import { partitionForKey } from './partitioner.js';

export interface ProducerOptions {
  /** 0, 1 or 'all'. Default 'all'. */
  acks?: 0 | 1 | 'all';
  /** How long the leader may wait for replicas on acks=all. Default 30 000 ms. */
  timeoutMs?: number;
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

const toBuffer = (v: Buffer | string | null | undefined): Buffer | null =>
  v === null || v === undefined ? null : Buffer.isBuffer(v) ? v : Buffer.from(v, 'utf8');

export const acksToWire = (acks: 0 | 1 | 'all'): Acks => (acks === 'all' ? -1 : acks);

/**
 * The Phase 2 producer: every record goes out as its own one-record batch, with no batching or retries.
 * Keyed records use murmur2(key) modulo the partition count; keyless records go round-robin.
 */
export class Producer {
  readonly cluster: ClusterClient;
  private readonly ownsCluster: boolean;
  private readonly acks: Acks;
  private readonly timeoutMs: number;
  private roundRobin = 0;

  constructor(cluster: ClusterClient | ClusterClientOptions, options: ProducerOptions = {}) {
    this.ownsCluster = !(cluster instanceof ClusterClient);
    this.cluster = cluster instanceof ClusterClient ? cluster : new ClusterClient(cluster);
    this.acks = acksToWire(options.acks ?? 'all');
    this.timeoutMs = options.timeoutMs ?? 30_000;
  }

  /** Sends one record and resolves with its offset once the broker acknowledges it. */
  async send(record: ProducerRecord): Promise<RecordMetadata> {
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
      throw new ProtocolError(ErrorCode.NOT_LEADER_OR_FOLLOWER, `${record.topic}-${partition} is offline`);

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
    const response = await this.cluster.send(meta.leader, ApiKey.Produce, body, {
      expectResponse: this.acks !== 0,
      timeoutMs: this.timeoutMs + 5_000,
    });
    if (this.acks === 0) return { topic: record.topic, partition, offset: -1 };
    const res = decodeProduceResponse(response);
    const result = res.topics[0]?.partitions[0];
    const code = result?.errorCode ?? res.errorCode;
    if (code !== ErrorCode.NONE || !result) {
      if (code === ErrorCode.NOT_LEADER_OR_FOLLOWER || code === ErrorCode.UNKNOWN_TOPIC_OR_PARTITION) {
        void this.cluster.refreshMetadata().catch(() => undefined);
      }
      throw new ProtocolError(code, result?.errorMessage ?? `${record.topic}-${partition}`);
    }
    return { topic: record.topic, partition, offset: result.baseOffset };
  }

  async close(): Promise<void> {
    if (this.ownsCluster) await this.cluster.close();
  }
}
