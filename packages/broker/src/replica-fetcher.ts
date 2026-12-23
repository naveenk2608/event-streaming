import { BrokerConnection } from '@tributary/client';
import { delay, type Logger } from '@tributary/common';
import {
  ApiKey,
  decodeFetchResponse,
  decodeJson,
  encodeFetchRequest,
  encodeJson,
  ErrorCode,
  offsetsForLeaderEpochResponseSchema,
  type BrokerInfo,
  type FetchPartitionResponse,
} from '@tributary/protocol';
import { NonContiguousAppendError } from '@tributary/storage';
import type { Partition } from './partition.js';

export interface ReplicaFetcherOptions {
  brokerId: number;
  logger: Logger;
  /** replica.fetch.max.wait.ms */
  fetchMaxWaitMs: number;
  fetchMaxBytes: number;
  truncation: 'leaderEpoch' | 'highWatermark';
  /** Test hook: while it returns true, fetchers finish truncation but do not fetch. */
  holdAfterTruncation?: () => boolean;
  /** Test hook: the address to dial for a leader, for example a Toxiproxy proxy in front of it. */
  leaderAddress?: (leader: BrokerInfo) => { host: string; port: number };
}

interface Assignment {
  partition: Partition;
  /** Set when the partition becomes a follower under a new leader epoch: find the divergence first. */
  needsTruncation: boolean;
}

/**
 * Copies the partitions this broker follows from one leader. Followers pull exactly as consumers do: each
 * Fetch carries this broker's replica id and its own log end offset, which doubles as its acknowledgement.
 */
export class ReplicaFetcher {
  private readonly assigned = new Map<string, Assignment>();
  private conn: BrokerConnection | undefined;
  private stopped = false;
  private paused = false;
  private wake: (() => void) | undefined;
  private loop: Promise<void> | undefined;

  constructor(
    private leader: BrokerInfo,
    private readonly options: ReplicaFetcherOptions,
  ) {}

  get leaderId(): number {
    return this.leader.brokerId;
  }

  get size(): number {
    return this.assigned.size;
  }

  setLeaderAddress(leader: BrokerInfo): void {
    if (leader.host !== this.leader.host || leader.port !== this.leader.port) {
      this.leader = leader;
      this.conn?.close();
      this.conn = undefined;
    }
  }

  add(partition: Partition, needsTruncation: boolean): void {
    const existing = this.assigned.get(partition.key);
    this.assigned.set(partition.key, {
      partition,
      needsTruncation: needsTruncation || (existing?.needsTruncation ?? false),
    });
    this.start();
    this.wake?.();
  }

  remove(key: string): void {
    this.assigned.delete(key);
  }

  /** Whether `key` is assigned here and still has to find its divergence point. */
  needsTruncation(key: string): boolean | undefined {
    return this.assigned.get(key)?.needsTruncation;
  }

  /** Test hook: stop fetching (like a frozen follower) until resume(). */
  pause(): void {
    this.paused = true;
  }

  resume(): void {
    this.paused = false;
    this.wake?.();
  }

  private start(): void {
    if (this.loop || this.stopped) return;
    this.loop = this.run();
  }

  private async idle(ms: number): Promise<void> {
    await Promise.race([delay(ms), new Promise<void>((r) => (this.wake = r))]);
    this.wake = undefined;
  }

  private async run(): Promise<void> {
    let backoff = 50;
    while (!this.stopped) {
      if (this.paused || this.assigned.size === 0) {
        await this.idle(200);
        continue;
      }
      try {
        await this.fetchOnce();
        backoff = 50;
      } catch (err) {
        if (this.stopped) break;
        this.options.logger.debug({ err, leader: this.leader.brokerId }, 'replica fetch failed');
        this.conn?.close();
        this.conn = undefined;
        await this.idle(backoff);
        backoff = Math.min(backoff * 2, 1_000);
      }
    }
  }

  private async connection(): Promise<BrokerConnection> {
    if (this.conn && !this.conn.isClosed) return this.conn;
    const target = this.options.leaderAddress?.(this.leader) ?? this.leader;
    this.conn = await BrokerConnection.connect({
      host: target.host,
      port: target.port,
      clientId: `replica-${this.options.brokerId}`,
      connectTimeoutMs: 3_000,
      requestTimeoutMs: this.options.fetchMaxWaitMs + 10_000,
    });
    return this.conn;
  }

  private async truncate(conn: BrokerConnection, a: Assignment): Promise<void> {
    const p = a.partition;
    if (this.options.truncation === 'highWatermark') {
      // The original rule: drop everything above our own high watermark. Simple, but it can lose or
      // diverge data in a double failure, which is why leader-epoch truncation replaced it.
      if (p.highWatermark < p.logEndOffset) await p.truncateTo(p.highWatermark);
      a.needsTruncation = false;
      return;
    }
    const latest = p.log.epochs.latest();
    if (!latest || p.logEndOffset === 0) {
      a.needsTruncation = false;
      return;
    }
    const body = await conn.request(
      ApiKey.OffsetsForLeaderEpoch,
      encodeJson({
        replicaId: this.options.brokerId,
        topics: [
          {
            topic: p.topic,
            partitions: [
              { partition: p.partition, currentLeaderEpoch: p.leaderEpoch, leaderEpoch: latest.epoch },
            ],
          },
        ],
      }),
    );
    const res = decodeJson(offsetsForLeaderEpochResponseSchema, body, 'OffsetsForLeaderEpoch response');
    const r = res.topics[0]?.partitions[0];
    if (!r || r.errorCode !== ErrorCode.NONE) {
      throw new Error(`OffsetsForLeaderEpoch for ${p.key} failed with ${r?.errorCode ?? res.errorCode}`);
    }
    let target: number;
    if (r.leaderEpoch < 0 || r.endOffset < 0) {
      // The leader knows no epoch this old: nothing we hold can be trusted.
      target = 0;
    } else {
      const localEnd =
        r.leaderEpoch === latest.epoch
          ? p.logEndOffset
          : p.log.epochs.endOffsetFor(r.leaderEpoch, p.logEndOffset).endOffset;
      target = Math.min(r.endOffset, localEnd, p.logEndOffset);
    }
    if (target < p.logEndOffset) {
      this.options.logger.info(
        {
          topic: p.topic,
          partition: p.partition,
          from: p.logEndOffset,
          to: target,
          leaderEpoch: r.leaderEpoch,
        },
        'follower truncated to where its log diverges from the leader',
      );
      await p.truncateTo(target);
    }
    a.needsTruncation = false;
  }

  private async fetchOnce(): Promise<void> {
    const conn = await this.connection();
    for (const a of [...this.assigned.values()]) {
      if (a.needsTruncation) await this.truncate(conn, a);
    }
    if (this.options.holdAfterTruncation?.()) {
      await this.idle(100);
      return;
    }
    const entries = [...this.assigned.values()].filter((a) => !a.needsTruncation);
    if (entries.length === 0) return;
    const epochs = new Map(entries.map((a) => [a.partition.key, a.partition.leaderEpoch]));
    const byTopic = new Map<string, Assignment[]>();
    for (const a of entries) byTopic.set(a.partition.topic, [...(byTopic.get(a.partition.topic) ?? []), a]);
    const body = await conn.request(
      ApiKey.Fetch,
      encodeFetchRequest({
        replicaId: this.options.brokerId,
        maxWaitMs: this.options.fetchMaxWaitMs,
        minBytes: 1,
        maxBytes: this.options.fetchMaxBytes,
        topics: [...byTopic].map(([topic, list]) => ({
          topic,
          partitions: list.map((a) => ({
            partition: a.partition.partition,
            currentLeaderEpoch: a.partition.leaderEpoch,
            fetchOffset: a.partition.logEndOffset,
            partitionMaxBytes: this.options.fetchMaxBytes,
          })),
        })),
      }),
    );
    const res = decodeFetchResponse(body);
    let backOff = false;
    for (const t of res.topics) {
      for (const pr of t.partitions) {
        const key = `${t.topic}:${pr.partition}`;
        const a = this.assigned.get(key);
        // Skip answers for partitions that moved or changed epoch while the fetch was in flight.
        if (!a || a.partition.leaderEpoch !== epochs.get(key)) continue;
        backOff = (await this.handle(a, pr)) || backOff;
      }
    }
    if (backOff) await this.idle(200);
  }

  /** Applies one partition's fetch result. Returns true when the fetcher should back off. */
  private async handle(a: Assignment, pr: FetchPartitionResponse): Promise<boolean> {
    const p = a.partition;
    switch (pr.errorCode) {
      case ErrorCode.NONE:
        if (pr.records.length > 0) {
          try {
            await p.appendAsFollower(pr.records);
          } catch (err) {
            if (err instanceof NonContiguousAppendError) {
              a.needsTruncation = true;
              return false;
            }
            throw err;
          }
        }
        p.updateFollowerHighWatermark(pr.highWatermark);
        return false;
      case ErrorCode.OFFSET_OUT_OF_RANGE:
        if (pr.logEndOffset >= 0 && p.logEndOffset > pr.logEndOffset) {
          await p.truncateTo(pr.logEndOffset);
        } else if (pr.logStartOffset >= 0 && p.logEndOffset < pr.logStartOffset) {
          await p.truncateFullyAndStartAt(pr.logStartOffset);
        }
        return false;
      default:
        // Not leader, fenced or unknown: wait for the controller's next LeaderAndIsr.
        return true;
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.wake?.();
    this.conn?.close();
    await this.loop?.catch(() => undefined);
  }
}

/** One fetcher per source broker, created and retired as LeaderAndIsr moves partitions around. */
export class ReplicaFetcherManager {
  private readonly fetchers = new Map<number, ReplicaFetcher>();
  private paused = false;
  /** Test hook: finish truncation but stop before fetching (used to reproduce double failures). */
  holdAfterTruncation = false;
  /**
   * Test hook: rewrites the leader address every fetcher dials, so a test can put a proxy between two
   * brokers and cut or slow that one link. Applies to connections made after it is set.
   */
  mapLeaderAddress: ((leader: BrokerInfo) => { host: string; port: number }) | undefined;
  private readonly options: ReplicaFetcherOptions;

  constructor(options: ReplicaFetcherOptions) {
    this.options = {
      ...options,
      holdAfterTruncation: () => this.holdAfterTruncation,
      leaderAddress: (leader) => this.mapLeaderAddress?.(leader) ?? leader,
    };
  }

  /** Whether the fetcher following `key` still has to truncate (undefined when not following it). */
  needsTruncation(key: string): boolean | undefined {
    for (const f of this.fetchers.values()) {
      const v = f.needsTruncation(key);
      if (v !== undefined) return v;
    }
    return undefined;
  }

  /** Follows `partition` from `leader`, optionally finding the divergence point first. */
  assign(partition: Partition, leader: BrokerInfo, needsTruncation: boolean): void {
    for (const [id, f] of this.fetchers) if (id !== leader.brokerId) f.remove(partition.key);
    let fetcher = this.fetchers.get(leader.brokerId);
    if (!fetcher) {
      fetcher = new ReplicaFetcher(leader, this.options);
      if (this.paused) fetcher.pause();
      this.fetchers.set(leader.brokerId, fetcher);
    } else {
      fetcher.setLeaderAddress(leader);
    }
    fetcher.add(partition, needsTruncation);
  }

  unassign(key: string): void {
    for (const f of this.fetchers.values()) f.remove(key);
  }

  /** Test hook: stop all follower fetching, like a frozen broker. */
  pause(): void {
    this.paused = true;
    for (const f of this.fetchers.values()) f.pause();
  }

  resume(): void {
    this.paused = false;
    for (const f of this.fetchers.values()) f.resume();
  }

  async stopAll(): Promise<void> {
    const all = [...this.fetchers.values()];
    this.fetchers.clear();
    await Promise.all(all.map((f) => f.stop()));
  }
}
