import { scanBatches } from '@tributary/protocol';
import type { AppendResult, PartitionLog, ReadResult } from '@tributary/storage';

export interface PartitionHooks {
  /** The log end offset moved (wakes follower fetches). */
  onAppend(partition: Partition): void;
  /** The high watermark moved (wakes consumer fetches and acks=all produces). */
  onHighWatermark(partition: Partition): void;
  /** Leadership or the leader epoch changed (completes parked produces and fetches with an error). */
  onLeadershipChange(partition: Partition): void;
}

export interface PartitionState {
  leader: number;
  leaderEpoch: number;
  replicas: number[];
  isr: number[];
  /** Bumps on every leader or ISR change; AlterPartition proposals carry it. */
  partitionEpoch: number;
}

export interface PartitionOptions {
  /** replica.lag.time.max.ms */
  replicaLagTimeMaxMs: number;
  /** min.insync.replicas for this topic. */
  minInsyncReplicas: number;
  /** Sends an ISR change to the controller; the caller applies the result with updateState. */
  proposeIsr: (partition: Partition, newIsr: number[]) => Promise<void>;
  hooks: PartitionHooks;
  /** Monotonic milliseconds; tests pass a fake clock. */
  now?: () => number;
}

interface FollowerState {
  /** The follower's log end offset, from its last fetch offset; −1 until it fetches. */
  logEndOffset: number;
  lastCaughtUpMs: number;
  lastFetchMs: number;
  /** The leader's log end offset when the follower last fetched. */
  lastFetchLeaderLogEnd: number;
}

/**
 * A partition this broker hosts: its log plus its replication state (docs/PLAN.md, "Replication and
 * failover"). As leader it tracks each follower's position from its fetches, keeps the high watermark at the
 * smallest log end offset across the in-sync replicas, and proposes ISR changes to the controller. As
 * follower it appends what it fetches and learns the high watermark from the leader.
 */
export class Partition {
  private hw: number;
  private readonly followers = new Map<number, FollowerState>();
  private isrChangeInFlight = false;
  private leaderEpochStartOffset: number;
  private readonly now: () => number;

  constructor(
    readonly topic: string,
    readonly partition: number,
    readonly log: PartitionLog,
    readonly brokerId: number,
    private state: PartitionState,
    private readonly options: PartitionOptions,
  ) {
    this.now = options.now ?? (() => performance.now());
    this.leaderEpochStartOffset = log.logEndOffset;
    // Without other in-sync replicas everything written is committed; otherwise the high watermark is
    // learned again from the followers' fetches (it only ever moves forward on a leader).
    this.hw = this.isSoleReplica() ? log.logEndOffset : 0;
    if (this.isLeader) this.resetFollowers();
  }

  get key(): string {
    return `${this.topic}:${this.partition}`;
  }

  get isLeader(): boolean {
    return this.state.leader === this.brokerId;
  }

  get leaderEpoch(): number {
    return this.state.leaderEpoch;
  }

  get currentState(): PartitionState {
    return this.state;
  }

  /** The point up to which every in-sync replica has the log; consumers never read past it. */
  get highWatermark(): number {
    return this.hw;
  }

  get logEndOffset(): number {
    return this.log.logEndOffset;
  }

  get logStartOffset(): number {
    return this.log.logStartOffset;
  }

  private isSoleReplica(): boolean {
    return this.state.isr.length === 1 && this.state.isr[0] === this.brokerId;
  }

  /** min.insync.replicas, capped at the replication factor (ADR 0004). */
  get effectiveMinInsyncReplicas(): number {
    return Math.max(1, Math.min(this.options.minInsyncReplicas, this.state.replicas.length));
  }

  /** acks=all writes need at least min.insync.replicas in the ISR. */
  hasEnoughInsyncReplicas(): boolean {
    return this.state.isr.length >= this.effectiveMinInsyncReplicas;
  }

  setMinInsyncReplicas(value: number): void {
    this.options.minInsyncReplicas = value;
  }

  private resetFollowers(): void {
    this.followers.clear();
    const now = this.now();
    for (const id of this.state.replicas) {
      if (id === this.brokerId) continue;
      this.followers.set(id, {
        logEndOffset: -1,
        lastCaughtUpMs: now,
        lastFetchMs: 0,
        lastFetchLeaderLogEnd: -1,
      });
    }
  }

  /** Applies a new leader/ISR state from LeaderAndIsr or an AlterPartition result. */
  updateState(state: PartitionState): void {
    const leadershipChanged =
      state.leader !== this.state.leader || state.leaderEpoch !== this.state.leaderEpoch;
    const replicasChanged = state.replicas.join() !== this.state.replicas.join();
    this.state = state;
    if (leadershipChanged) {
      this.isrChangeInFlight = false;
      if (this.isLeader) {
        this.leaderEpochStartOffset = this.log.logEndOffset;
        this.resetFollowers();
      } else {
        this.followers.clear();
      }
      this.options.hooks.onLeadershipChange(this);
    } else if (replicasChanged && this.isLeader) {
      this.resetFollowers();
    }
    if (this.isLeader) this.maybeAdvanceHighWatermark();
  }

  // ---- leader ---------------------------------------------------------------------------------------

  /**
   * A follower fetched from `fetchOffset`, which is its log end offset. It counts as caught up if it has
   * reached the leader's log end, or the log end the leader had at the follower's previous fetch.
   */
  recordFollowerFetch(replicaId: number, fetchOffset: number): void {
    if (!this.isLeader) return;
    const st = this.followers.get(replicaId);
    if (!st) return;
    const now = this.now();
    const leaderLogEnd = this.log.logEndOffset;
    if (fetchOffset >= leaderLogEnd) {
      st.lastCaughtUpMs = now;
    } else if (st.lastFetchLeaderLogEnd >= 0 && fetchOffset >= st.lastFetchLeaderLogEnd) {
      st.lastCaughtUpMs = Math.max(st.lastCaughtUpMs, st.lastFetchMs);
    }
    st.logEndOffset = fetchOffset;
    st.lastFetchLeaderLogEnd = leaderLogEnd;
    st.lastFetchMs = now;
    this.maybeExpandIsr(replicaId);
    this.maybeAdvanceHighWatermark();
  }

  /** Followers in the ISR that have not caught up within replica.lag.time.max.ms. */
  outOfSyncReplicas(): number[] {
    const now = this.now();
    return this.state.isr.filter((id) => {
      if (id === this.brokerId) return false;
      const st = this.followers.get(id);
      return !st || now - st.lastCaughtUpMs > this.options.replicaLagTimeMaxMs;
    });
  }

  /** Proposes dropping lagging followers from the ISR. */
  maybeShrinkIsr(): void {
    if (!this.isLeader || this.isrChangeInFlight) return;
    const lagging = this.outOfSyncReplicas();
    if (lagging.length === 0) return;
    this.propose(this.state.isr.filter((id) => !lagging.includes(id)));
  }

  private maybeExpandIsr(replicaId: number): void {
    if (!this.isLeader || this.isrChangeInFlight || this.state.isr.includes(replicaId)) return;
    const st = this.followers.get(replicaId);
    if (!st || st.logEndOffset < this.hw || st.logEndOffset < this.leaderEpochStartOffset) return;
    const order = this.state.replicas;
    const newIsr = [...this.state.isr, replicaId].sort((a, b) => order.indexOf(a) - order.indexOf(b));
    this.propose(newIsr);
  }

  private propose(newIsr: number[]): void {
    this.isrChangeInFlight = true;
    this.options
      .proposeIsr(this, newIsr)
      .catch(() => undefined)
      .finally(() => {
        this.isrChangeInFlight = false;
      });
  }

  private computeHighWatermark(): number {
    let hw = this.log.logEndOffset;
    for (const id of this.state.isr) {
      if (id === this.brokerId) continue;
      const leo = this.followers.get(id)?.logEndOffset ?? -1;
      if (leo < 0) return this.hw; // a member we have not heard from yet holds the watermark
      hw = Math.min(hw, leo);
    }
    return hw;
  }

  private maybeAdvanceHighWatermark(): void {
    const next = this.computeHighWatermark();
    if (next > this.hw) {
      this.hw = next;
      this.options.hooks.onHighWatermark(this);
    }
  }

  /**
   * Appends as leader. Validation and enqueueing happen synchronously, so batches from one connection keep
   * their order; the promise resolves once the batch is written.
   */
  appendAsLeader(batch: Buffer): Promise<AppendResult> {
    const pending = this.log.appendAsLeader(batch, this.state.leaderEpoch);
    return pending.then((result) => {
      this.options.hooks.onAppend(this);
      this.maybeAdvanceHighWatermark();
      return result;
    });
  }

  /** Reads for a consumer (up to the high watermark) or a follower (up to the log end). */
  read(offset: number, maxBytes: number, upTo: 'highWatermark' | 'logEnd'): Promise<ReadResult> {
    return this.log.read(offset, {
      maxBytes,
      maxOffset: upTo === 'highWatermark' ? this.hw : this.log.logEndOffset,
    });
  }

  // ---- follower -------------------------------------------------------------------------------------

  /** Appends the batches a follower fetched, keeping the leader's offsets. */
  async appendAsFollower(records: Buffer): Promise<void> {
    for (const b of scanBatches(records)) {
      await this.log.appendAsFollower(records.subarray(b.position, b.position + b.size));
    }
    if (records.length > 0) this.options.hooks.onAppend(this);
  }

  /** A follower's high watermark is the leader's, capped at what it has itself. */
  updateFollowerHighWatermark(leaderHighWatermark: number): void {
    if (this.isLeader) return;
    const next = Math.min(leaderHighWatermark, this.log.logEndOffset);
    if (next !== this.hw) {
      const advanced = next > this.hw;
      this.hw = next;
      if (advanced) this.options.hooks.onHighWatermark(this);
    }
  }

  /** Drops records at or after `offset` (a follower whose log diverged from the leader's). */
  async truncateTo(offset: number): Promise<void> {
    await this.log.truncateTo(offset);
    if (this.hw > this.log.logEndOffset) this.hw = this.log.logEndOffset;
  }

  async truncateFullyAndStartAt(offset: number): Promise<void> {
    await this.log.truncateFullyAndStartAt(offset);
    this.hw = offset;
  }
}
