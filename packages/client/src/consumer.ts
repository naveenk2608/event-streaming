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
import { GroupMembership, type GroupOptions } from './group.js';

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
 * Reads records either from partitions assigned by hand (`assign`) or as a member of a consumer group
 * (`subscribe`), where the coordinator splits the partitions. Each poll fetches from every assigned
 * partition's leader, in parallel per leader, and returns records in order within each partition.
 *
 * In a group, offsets are committed after processing: positions advance when poll returns records, and the
 * next poll (or the auto-commit interval) commits them, so a crash in between replays a few records.
 */
export class Consumer {
  readonly cluster: ClusterClient;
  private readonly ownsCluster: boolean;
  private readonly admin: AdminClient;
  private readonly options: Required<ConsumerOptions>;
  private assigned: TopicPartition[] = [];
  private readonly positions = new Map<string, number>();
  private group: GroupMembership | undefined;
  private lastCommitAt = 0;
  /**
   * Partitions from the latest join whose committed offsets are not loaded yet. Until they are, poll retries
   * the load instead of fetching, so a failed OffsetFetch never falls back to auto.offset.reset.
   */
  private offsetsToLoad: TopicPartition[] | undefined;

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

  /** Joins a consumer group for these topics; the coordinator assigns the partitions on the next poll. */
  subscribe(topics: string[], group: GroupOptions): void {
    this.group = new GroupMembership(this.cluster, topics, group, this.cluster.logger);
    this.assigned = [];
    this.positions.clear();
    this.offsetsToLoad = undefined;
  }

  /** The group membership, when subscribed (member id, generation). */
  get membership(): GroupMembership | undefined {
    return this.group;
  }

  /** Commits the current positions to the group now. */
  async commitSync(): Promise<void> {
    if (!this.group) throw new Error('commitSync needs a group (subscribe first)');
    await this.group.commit(this.currentPositions());
    this.lastCommitAt = performance.now();
  }

  private currentPositions(): { topic: string; partition: number; offset: number }[] {
    return this.assigned.flatMap((tp) => {
      const offset = this.positions.get(tpKey(tp.topic, tp.partition));
      return offset === undefined ? [] : [{ topic: tp.topic, partition: tp.partition, offset }];
    });
  }

  /** Rejoins the group after a rebalance and starts each new partition at its committed offset. */
  private async rejoin(group: GroupMembership): Promise<void> {
    if (group.generation >= 0 && (group.options.autoCommit ?? true)) {
      // Commit what was processed before giving the partitions up (eager rebalance).
      await group.commit(this.currentPositions()).catch(() => undefined);
    }
    const assignment = await group.join();
    this.assigned = assignment;
    this.positions.clear();
    this.offsetsToLoad = assignment;
    await this.loadCommitted(group);
  }

  /** Starts each newly assigned partition at its committed offset (auto.offset.reset covers the rest). */
  private async loadCommitted(group: GroupMembership): Promise<void> {
    const partitions = this.offsetsToLoad;
    if (!partitions) return;
    if (partitions.length > 0) {
      for (const c of await group.committed(partitions)) {
        if (c.offset >= 0) this.positions.set(tpKey(c.topic, c.partition), c.offset);
      }
    }
    this.offsetsToLoad = undefined;
    this.lastCommitAt = performance.now();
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
    const group = this.group;
    if (group) {
      if (group.needsRejoin) await this.rejoin(group);
      else await this.loadCommitted(group);
      const interval = group.options.autoCommitIntervalMs ?? 5_000;
      if ((group.options.autoCommit ?? true) && performance.now() - this.lastCommitAt >= interval) {
        await group.commit(this.currentPositions()).catch(() => undefined);
        this.lastCommitAt = performance.now();
      }
    }
    if (this.assigned.length === 0) {
      if (group) await new Promise((r) => setTimeout(r, Math.min(maxWaitMs, 100)));
      return [];
    }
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
    // Each leader's fetch advances its own positions, so records from the leaders that answered are
    // returned even when another leader is down; dropping them would skip them for good.
    const results = await Promise.allSettled(
      [...byLeader].map(([leader, tps]) =>
        leader < 0 ? Promise.resolve([] as ConsumerRecord[]) : this.fetchFrom(leader, tps, maxWaitMs),
      ),
    );
    const failed = results.filter((r): r is PromiseRejectedResult => r.status === 'rejected');
    if (failed.length === results.length && failed[0]) throw failed[0].reason;
    return results.flatMap((r) => (r.status === 'fulfilled' ? r.value : []));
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

  /** Leaves the group (committing first when auto-commit is on) and closes owned connections. */
  async close(): Promise<void> {
    if (this.group) {
      if ((this.group.options.autoCommit ?? true) && this.group.generation >= 0) {
        await this.group.commit(this.currentPositions()).catch(() => undefined);
      }
      await this.group.leave();
    }
    if (this.ownsCluster) await this.cluster.close();
  }

  /** Test hook: stop heartbeating without leaving the group, like a crashed process. */
  abandon(): void {
    this.group?.stopHeartbeats();
  }
}
