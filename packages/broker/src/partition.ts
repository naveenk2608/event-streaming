import type { AppendResult, PartitionLog, ReadResult } from '@tributary/storage';

export interface PartitionHooks {
  /** The log end offset moved (wakes follower fetches). */
  onAppend(partition: Partition): void;
  /** The high watermark moved (wakes consumer fetches and acks=all produces). */
  onHighWatermark(partition: Partition): void;
}

export interface PartitionState {
  leader: number;
  leaderEpoch: number;
  replicas: number[];
  isr: number[];
  /** Bumps on every leader or ISR change; AlterPartition proposals carry it. */
  partitionEpoch: number;
}

/**
 * A partition this broker hosts: its log plus its replication state. In Phase 2 every partition has one
 * replica, so the in-sync replica set is just this broker and the high watermark equals the log end.
 */
export class Partition {
  private hw: number;

  constructor(
    readonly topic: string,
    readonly partition: number,
    readonly log: PartitionLog,
    readonly brokerId: number,
    private state: PartitionState,
    private readonly hooks: PartitionHooks,
  ) {
    this.hw = this.computeHighWatermark();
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

  updateState(state: PartitionState): void {
    this.state = state;
    this.maybeAdvanceHighWatermark();
  }

  private computeHighWatermark(): number {
    // Only this replica is in sync until replication arrives in Phase 4.
    return this.log.logEndOffset;
  }

  private maybeAdvanceHighWatermark(): void {
    const next = this.computeHighWatermark();
    if (next > this.hw) {
      this.hw = next;
      this.hooks.onHighWatermark(this);
    }
  }

  /**
   * Appends as leader. Validation and enqueueing happen synchronously, so batches from one connection keep
   * their order; the promise resolves once the batch is written.
   */
  appendAsLeader(batch: Buffer): Promise<AppendResult> {
    const pending = this.log.appendAsLeader(batch, this.state.leaderEpoch);
    return pending.then((result) => {
      this.hooks.onAppend(this);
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
}
