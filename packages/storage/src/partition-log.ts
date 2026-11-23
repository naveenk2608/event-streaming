import { mkdir, readdir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { SerialQueue, type Logger } from '@tributary/common';
import { nextOffsetAfter, stampBatch, validateBatch, type RecordBatchHeader } from '@tributary/protocol';
import { resolveLogConfig, type LogConfig } from './config.js';
import { LogClosedError, NonContiguousAppendError, OffsetOutOfRangeError } from './errors.js';
import { LEADER_EPOCH_CHECKPOINT_FILE, LeaderEpochCache } from './leader-epoch-cache.js';
import { ProducerStateManager } from './producer-state.js';
import { parseSegmentFileName, Segment, type RecoveryReport } from './segment.js';

export interface PartitionLogOptions {
  config?: Partial<LogConfig>;
  /** Run crash recovery on the active segment; set when there was no clean shutdown. */
  recover?: boolean;
  logger?: Logger;
  /** Wall clock for segment.ms and retention.ms; tests pass a fake one. */
  clock?: () => number;
  /** Where a brand-new log starts. Default 0. */
  initialOffset?: number;
}

export interface AppendResult {
  baseOffset: number;
  lastOffset: number;
  logEndOffset: number;
  maxTimestamp: number;
  recordCount: number;
  /**
   * True when an idempotent producer resent a batch already in the log: nothing was written, and the
   * offsets are those of the original batch.
   */
  duplicate?: boolean;
}

export interface ReadOptions {
  /** Soft cap on returned bytes; the first batch is returned whole even if larger. */
  maxBytes: number;
  /** Exclusive upper bound: consumers pass the high watermark, followers the log end offset. */
  maxOffset?: number;
}

export interface ReadResult {
  /** Whole raw record batches, exactly as stored. */
  records: Buffer;
  logStartOffset: number;
  logEndOffset: number;
}

export interface SegmentInfo {
  baseOffset: number;
  nextOffset: number;
  size: number;
}

/**
 * One partition's append-only log: a directory of segments. Appends go through a per-partition queue,
 * one at a time; reads run concurrently and only see complete batches.
 */
export class PartitionLog {
  private readonly queue = new SerialQueue();
  private flushTimer: NodeJS.Timeout | undefined;
  private closed = false;
  /** Idempotent-producer sequences, rebuilt from batch headers on open and after truncation. */
  readonly producers = new ProducerStateManager();

  private constructor(
    readonly dir: string,
    private config: LogConfig,
    private segments: Segment[],
    readonly epochs: LeaderEpochCache,
    private readonly clock: () => number,
    private readonly logger: Logger | undefined,
  ) {
    this.scheduleFlush();
  }

  static async open(dir: string, options: PartitionLogOptions = {}): Promise<PartitionLog> {
    const config = resolveLogConfig(options.config);
    const clock = options.clock ?? Date.now;
    await mkdir(dir, { recursive: true });
    const names = await readdir(dir);
    for (const stray of names.filter((n) => n.endsWith('.tmp'))) await rm(join(dir, stray), { force: true });
    const bases = names
      .map(parseSegmentFileName)
      .filter((b): b is number => b !== undefined)
      .sort((a, b) => a - b);

    const segments: Segment[] = [];
    let recovery: RecoveryReport | undefined;
    if (bases.length === 0) {
      segments.push(
        await Segment.create(dir, options.initialOffset ?? 0, config.indexIntervalBytes, clock()),
      );
    } else {
      for (let i = 0; i < bases.length; i++) {
        const active = i === bases.length - 1;
        const opened = await Segment.open(dir, bases[i] as number, {
          indexIntervalBytes: config.indexIntervalBytes,
          recover: active && (options.recover ?? false),
          active,
          nextBaseOffset: bases[i + 1],
          createdAtMs: clock(),
        });
        segments.push(opened.segment);
        if (opened.recovery) recovery = opened.recovery;
      }
    }
    const epochs = await LeaderEpochCache.open(join(dir, LEADER_EPOCH_CHECKPOINT_FILE));
    const log = new PartitionLog(dir, config, segments, epochs, clock, options.logger);
    await epochs.truncateFromEnd(log.logEndOffset);
    await epochs.truncateFromStart(log.logStartOffset);
    await log.rebuildProducerState();
    if (recovery && recovery.truncatedBytes > 0) {
      options.logger?.warn(
        { dir, ...recovery, logEndOffset: log.logEndOffset },
        'recovery truncated a torn or corrupt tail',
      );
    }
    return log;
  }

  private get active(): Segment {
    return this.segments[this.segments.length - 1] as Segment;
  }

  /** LEO: the offset the next appended record will get. */
  get logEndOffset(): number {
    return this.active.nextOffset;
  }

  /** The first offset still stored; moves forward when retention deletes segments. */
  get logStartOffset(): number {
    return (this.segments[0] as Segment).baseOffset;
  }

  get sizeBytes(): number {
    return this.segments.reduce((sum, s) => sum + s.size, 0);
  }

  get segmentInfo(): SegmentInfo[] {
    return this.segments.map((s) => ({ baseOffset: s.baseOffset, nextOffset: s.nextOffset, size: s.size }));
  }

  get currentConfig(): LogConfig {
    return this.config;
  }

  /** Applies new topic settings; affects the next roll, flush and retention check. */
  updateConfig(partial: Partial<LogConfig>): void {
    this.config = resolveLogConfig({ ...this.config, ...partial });
    this.scheduleFlush();
  }

  private scheduleFlush(): void {
    if (this.flushTimer) clearInterval(this.flushTimer);
    this.flushTimer = undefined;
    if (this.config.flushMs > 0 && !this.closed) {
      this.flushTimer = setInterval(() => {
        if (this.active.isDirty) {
          this.queue
            .run(() => this.active.flush())
            .catch((err: unknown) => {
              this.logger?.error({ err, dir: this.dir }, 'periodic flush failed');
            });
        }
      }, this.config.flushMs);
      this.flushTimer.unref();
    }
  }

  private ensureOpen(): void {
    if (this.closed) throw new LogClosedError(`Partition log ${this.dir}`);
  }

  /** Replays every batch header into the producer state (only producer fields are read). */
  private async rebuildProducerState(): Promise<void> {
    this.producers.clear();
    for (const segment of this.segments) {
      for await (const header of segment.headers()) this.producers.update(header);
    }
  }

  /**
   * Leader append: checks the CRC and, for an idempotent producer, the sequence; stamps baseOffset with
   * the LEO and leaderEpoch with the leader's epoch, writes the batch and advances the LEO. The batch
   * buffer is stamped in place. A resent batch already in the log is not written again: the result carries
   * the original offsets and `duplicate: true`. A sequence gap rejects with OutOfOrderSequenceError.
   */
  appendAsLeader(batch: Buffer, leaderEpoch: number): Promise<AppendResult> {
    const header = validateBatch(batch);
    return this.queue.run(async () => {
      this.ensureOpen();
      const original = this.producers.check(header);
      if (original) {
        return {
          baseOffset: original.baseOffset,
          lastOffset: original.lastOffset,
          logEndOffset: this.logEndOffset,
          maxTimestamp: header.maxTimestamp,
          recordCount: header.recordCount,
          duplicate: true,
        };
      }
      const baseOffset = this.logEndOffset;
      stampBatch(batch, baseOffset, leaderEpoch);
      return this.write(batch, { ...header, baseOffset, leaderEpoch });
    });
  }

  /** Follower append: the batch keeps the leader's offsets, which must continue this log exactly. */
  appendAsFollower(batch: Buffer): Promise<AppendResult> {
    const header = validateBatch(batch);
    return this.queue.run(async () => {
      this.ensureOpen();
      if (header.baseOffset !== this.logEndOffset) {
        throw new NonContiguousAppendError(this.logEndOffset, header.baseOffset);
      }
      return this.write(batch, header);
    });
  }

  private async write(batch: Buffer, header: RecordBatchHeader): Promise<AppendResult> {
    await this.maybeRoll(batch.length);
    await this.active.append(batch, header);
    this.producers.update(header);
    await this.epochs.assign(header.leaderEpoch, header.baseOffset);
    if (this.config.flushMs === 0) await this.active.flush();
    return {
      baseOffset: header.baseOffset,
      lastOffset: nextOffsetAfter(header) - 1,
      logEndOffset: this.logEndOffset,
      maxTimestamp: header.maxTimestamp,
      recordCount: header.recordCount,
    };
  }

  private async maybeRoll(incomingBytes: number): Promise<void> {
    const active = this.active;
    if (active.size === 0) return;
    const tooBig = active.size + incomingBytes > this.config.segmentBytes;
    const tooOld = this.clock() - active.createdAtMs >= this.config.segmentMs;
    if (!tooBig && !tooOld) return;
    await active.flush();
    const next = await Segment.create(
      this.dir,
      active.nextOffset,
      this.config.indexIntervalBytes,
      this.clock(),
    );
    this.segments.push(next);
    this.logger?.debug({ dir: this.dir, baseOffset: next.baseOffset }, 'rolled segment');
  }

  private segmentIndexFor(offset: number): number {
    let lo = 0;
    let hi = this.segments.length - 1;
    while (lo < hi) {
      const mid = (lo + hi + 1) >>> 1;
      if ((this.segments[mid] as Segment).baseOffset <= offset) lo = mid;
      else hi = mid - 1;
    }
    return lo;
  }

  /**
   * Reads whole batches from `offset`: up to `maxBytes` but always at least one batch, and never a batch
   * reaching past `maxOffset`. Throws OffsetOutOfRangeError below the log start or past the LEO.
   */
  async read(offset: number, options: ReadOptions): Promise<ReadResult> {
    this.ensureOpen();
    const logStartOffset = this.logStartOffset;
    const logEndOffset = this.logEndOffset;
    if (offset < logStartOffset || offset > logEndOffset) {
      throw new OffsetOutOfRangeError(offset, logStartOffset, logEndOffset);
    }
    const limit = Math.min(options.maxOffset ?? logEndOffset, logEndOffset);
    const empty = { records: Buffer.alloc(0), logStartOffset, logEndOffset };
    if (offset >= limit) return empty;
    for (let i = this.segmentIndexFor(offset); i < this.segments.length; i++) {
      const records = await (this.segments[i] as Segment).read(offset, options.maxBytes, limit);
      if (records.length > 0) return { records, logStartOffset, logEndOffset };
    }
    return empty;
  }

  /**
   * Removes every record at or after `offset` (whole batches; see Segment.truncateTo). Replication uses
   * this when a follower must drop records the new leader never had.
   */
  truncateTo(offset: number): Promise<void> {
    return this.queue.run(async () => {
      this.ensureOpen();
      if (offset >= this.logEndOffset) return;
      const doomed = this.segments.filter((s) => s.baseOffset >= offset);
      const kept = this.segments.filter((s) => s.baseOffset < offset);
      if (kept.length === 0) {
        const fresh = await Segment.create(this.dir, offset, this.config.indexIntervalBytes, this.clock());
        this.segments = [fresh];
        for (const s of doomed) if (s.baseOffset !== offset) await s.delete();
        // A doomed segment at exactly `offset` shares its file names with `fresh`, which already reset them.
        for (const s of doomed) if (s.baseOffset === offset) await s.close();
      } else {
        this.segments = kept;
        for (const s of doomed) await s.delete();
        await this.active.truncateTo(offset);
      }
      await this.epochs.truncateFromEnd(this.logEndOffset);
      // The removed batches may have been some producers' newest; replay what is left.
      await this.rebuildProducerState();
      this.logger?.info({ dir: this.dir, offset, logEndOffset: this.logEndOffset }, 'truncated log');
    });
  }

  /**
   * Drops the whole log and starts empty at `offset`. A follower uses this when it has fallen behind the
   * leader's log start offset, so nothing it holds can be continued.
   */
  truncateFullyAndStartAt(offset: number): Promise<void> {
    return this.queue.run(async () => {
      this.ensureOpen();
      const doomed = this.segments;
      const fresh = await Segment.create(this.dir, offset, this.config.indexIntervalBytes, this.clock());
      this.segments = [fresh];
      for (const s of doomed) {
        if (s.baseOffset === offset) await s.close();
        else await s.delete();
      }
      await this.epochs.truncateFromEnd(0);
      this.producers.clear();
      this.logger?.info({ dir: this.dir, offset }, 'truncated the whole log');
    });
  }

  /**
   * Deletes closed segments whose newest timestamp is older than retention.ms, then the oldest ones while
   * the partition is over retention.bytes. Never touches the active segment. Returns how many it deleted.
   */
  deleteRetainedSegments(): Promise<number> {
    return this.queue.run(async () => {
      this.ensureOpen();
      const closedSegments = this.segments.slice(0, -1);
      let count = 0;
      if (this.config.retentionMs >= 0) {
        const cutoff = this.clock() - this.config.retentionMs;
        for (const seg of closedSegments) {
          if ((await seg.maxTimestamp()) < cutoff) count += 1;
          else break;
        }
      }
      if (this.config.retentionBytes >= 0) {
        let excess = this.sizeBytes - this.config.retentionBytes;
        for (let i = 0; i < count; i++) excess -= (closedSegments[i] as Segment).size;
        for (let i = count; i < closedSegments.length; i++) {
          const size = (closedSegments[i] as Segment).size;
          if (excess - size < 0) break;
          excess -= size;
          count += 1;
        }
      }
      if (count === 0) return 0;
      const doomed = this.segments.slice(0, count);
      this.segments = this.segments.slice(count);
      for (const seg of doomed) await seg.delete();
      await this.epochs.truncateFromStart(this.logStartOffset);
      this.logger?.info(
        { dir: this.dir, deleted: count, logStartOffset: this.logStartOffset },
        'retention deleted segments',
      );
      return count;
    });
  }

  /** fsyncs the active segment and its index. */
  flush(): Promise<void> {
    return this.queue.run(async () => {
      this.ensureOpen();
      await this.active.flush();
    });
  }

  /** Flushes and closes every file. Pending appends finish first. */
  close(): Promise<void> {
    if (this.flushTimer) clearInterval(this.flushTimer);
    this.flushTimer = undefined;
    return this.queue.run(async () => {
      if (this.closed) return;
      this.closed = true;
      await this.active.flush();
      for (const s of this.segments) await s.close();
    });
  }

  /** Closes the log and removes its directory. */
  async delete(): Promise<void> {
    await this.close();
    await rm(this.dir, { recursive: true, force: true });
  }
}
