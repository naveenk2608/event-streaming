import {
  ApiKey,
  CONSUMER_REPLICA_ID,
  decodeFetchResponse,
  decodeRecordBatch,
  encodeFetchRequest,
  ErrorCode,
  ProtocolError,
  scanBatches,
  type RecordHeader,
} from '@tributary/protocol';
import { AdminClient } from './admin.js';
import { ClusterClient, type ClusterClientOptions } from './cluster.js';

export interface ConsumerOptions {
  /** Where to start when a partition has no position: 'earliest' or 'latest' (default). */
  autoOffsetReset?: 'earliest' | 'latest';
  /** fetch.min.bytes, default 1. */
  fetchMinBytes?: number;
  /** fetch.max.wait.ms, default 500. */
  fetchMaxWaitMs?: number;
  /** Per-partition cap, default 1 MiB. */
  maxPartitionFetchBytes?: number;
  /** Per-request cap, default 50 MiB. */
  fetchMaxBytes?: number;
}

export interface TopicPartition {
  topic: string;
  partition: number;
}

export interface ConsumerRecord {
  topic: string;
  partition: number;
  offset: number;
  timestamp: number;
  key: Buffer | null;
  value: Buffer | null;
  headers: RecordHeader[];
}

const tpKey = (topic: string, partition: number): string => `${topic}\u0000${partition}`;

/**
 * Reads records from partitions it is assigned by hand (`assign`). Each poll fetches from every assigned
 * partition's leader, in parallel per leader, and returns records in order within each partition.
 */
export class Consumer {
  readonly cluster: ClusterClient;
  private readonly ownsCluster: boolean;
  private readonly admin: AdminClient;
  private readonly options: Required<ConsumerOptions>;
  private assigned: TopicPartition[] = [];
  private readonly positions = new Map<string, number>();

  constructor(cluster: ClusterClient | ClusterClientOptions, options: ConsumerOptions = {}) {
    this.ownsCluster = !(cluster instanceof ClusterClient);
    this.cluster = cluster instanceof ClusterClient ? cluster : new ClusterClient(cluster);
    this.admin = new AdminClient(this.cluster);
    this.options = {
      autoOffsetReset: options.autoOffsetReset ?? 'latest',
      fetchMinBytes: options.fetchMinBytes ?? 1,
      fetchMaxWaitMs: options.fetchMaxWaitMs ?? 500,
      maxPartitionFetchBytes: options.maxPartitionFetchBytes ?? 1024 * 1024,
      fetchMaxBytes: options.fetchMaxBytes ?? 50 * 1024 * 1024,
    };
  }

  /** Replaces the assignment. Positions of partitions that stay assigned are kept. */
  assign(partitions: TopicPartition[]): void {
    const keep = new Set(partitions.map((p) => tpKey(p.topic, p.partition)));
    for (const k of [...this.positions.keys()]) if (!keep.has(k)) this.positions.delete(k);
    this.assigned = [...partitions];
  }

  assignment(): TopicPartition[] {
    return [...this.assigned];
  }

  /** Sets the next offset to read. */
  seek(topic: string, partition: number, offset: number): void {
    this.positions.set(tpKey(topic, partition), offset);
  }

  /** The next offset this consumer will read, or undefined before the first poll. */
  position(topic: string, partition: number): number | undefined {
    return this.positions.get(tpKey(topic, partition));
  }

  private async resetPosition(tp: TopicPartition): Promise<number> {
    const offset = await this.admin.listOffset(tp.topic, tp.partition, this.options.autoOffsetReset);
    this.positions.set(tpKey(tp.topic, tp.partition), offset);
    return offset;
  }

  /** Fetches once from every assigned partition and returns the records, in order per partition. */
  async poll(maxWaitMs = this.options.fetchMaxWaitMs): Promise<ConsumerRecord[]> {
    if (this.assigned.length === 0) return [];
    for (const tp of this.assigned) {
      if (!this.positions.has(tpKey(tp.topic, tp.partition))) await this.resetPosition(tp);
    }
    const byLeader = new Map<number, TopicPartition[]>();
    for (const tp of this.assigned) {
      const meta = await this.cluster.partition(tp.topic, tp.partition);
      const list = byLeader.get(meta.leader) ?? [];
      list.push(tp);
      byLeader.set(meta.leader, list);
    }
    const results = await Promise.all(
      [...byLeader].map(([leader, tps]) =>
        leader < 0 ? Promise.resolve([] as ConsumerRecord[]) : this.fetchFrom(leader, tps, maxWaitMs),
      ),
    );
    return results.flat();
  }

  private async fetchFrom(
    leader: number,
    tps: TopicPartition[],
    maxWaitMs: number,
  ): Promise<ConsumerRecord[]> {
    const byTopic = new Map<string, number[]>();
    for (const tp of tps) byTopic.set(tp.topic, [...(byTopic.get(tp.topic) ?? []), tp.partition]);
    const request = {
      replicaId: CONSUMER_REPLICA_ID,
      maxWaitMs,
      minBytes: this.options.fetchMinBytes,
      maxBytes: this.options.fetchMaxBytes,
      topics: [...byTopic].map(([topic, partitions]) => ({
        topic,
        partitions: partitions.map((partition) => ({
          partition,
          currentLeaderEpoch: -1,
          fetchOffset: this.positions.get(tpKey(topic, partition)) as number,
          partitionMaxBytes: this.options.maxPartitionFetchBytes,
        })),
      })),
    };
    let body: Buffer;
    try {
      body = await this.cluster.send(leader, ApiKey.Fetch, encodeFetchRequest(request), {
        timeoutMs: maxWaitMs + 30_000,
      });
    } catch (err) {
      await this.cluster.refreshMetadata().catch(() => undefined);
      throw err;
    }
    const res = decodeFetchResponse(body);
    if (res.errorCode !== ErrorCode.NONE) throw new ProtocolError(res.errorCode, 'Fetch');
    const records: ConsumerRecord[] = [];
    let needsRefresh = false;
    for (const t of res.topics) {
      for (const p of t.partitions) {
        const key = tpKey(t.topic, p.partition);
        if (p.errorCode === ErrorCode.OFFSET_OUT_OF_RANGE) {
          await this.resetPosition({ topic: t.topic, partition: p.partition });
          continue;
        }
        if (p.errorCode !== ErrorCode.NONE) {
          if (new ProtocolError(p.errorCode).retriable) {
            needsRefresh = true;
            continue;
          }
          throw new ProtocolError(p.errorCode, `${t.topic}-${p.partition}`);
        }
        let position = this.positions.get(key) as number;
        for (const scanned of scanBatches(p.records)) {
          const batch = p.records.subarray(scanned.position, scanned.position + scanned.size);
          const decoded = await decodeRecordBatch(batch);
          for (const r of decoded.records) {
            if (r.offset < position) continue; // a fetch from mid-batch returns the whole batch
            records.push({ topic: t.topic, partition: p.partition, ...r });
          }
          position = Math.max(position, scanned.header.baseOffset + scanned.header.lastOffsetDelta + 1);
        }
        this.positions.set(key, position);
      }
    }
    if (needsRefresh) await this.cluster.refreshMetadata().catch(() => undefined);
    return records;
  }

  async close(): Promise<void> {
    if (this.ownsCluster) await this.cluster.close();
  }
}
