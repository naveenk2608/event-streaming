import { mkdir, readdir, rename, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { SerialQueue, type Logger } from '@tributary/common';
import {
  CorruptRecordBatchError,
  decodeRecordBatch,
  encodeCompactedBatch,
  isCompacted,
  nextOffsetAfter,
  scanBatches,
  stampBatch,
  validateBatch,
  type RecordBatchHeader,
} from '@tributary/protocol';
import { resolveLogConfig, type LogConfig } from './config.js';
import { LogClosedError, NonContiguousAppendError, OffsetOutOfRangeError } from './errors.js';
import { LEADER_EPOCH_CHECKPOINT_FILE, LeaderEpochCache } from './leader-epoch-cache.js';
import { ProducerStateManager } from './producer-state.js';
import { selectCompactionRecords } from './log-compaction.js';
import { parseSegmentFileName, Segment, segmentFileStem, type RecoveryReport } from './segment.js';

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

export interface CompactionResult {
  /** Closed segments that were rewritten. */
  segmentsRewritten: number;
  recordsRemoved: number;
  bytesBefore: number;
  bytesAfter: number;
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
  /** Set while compaction swaps a segment's files; reads wait for it. */
  private swap: Promise<void> | undefined;
  /** Compaction runs one at a time per log. */
  private compacting = false;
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
    if (isCompacted(header)) {
      throw new CorruptRecordBatchError('Only log compaction writes compacted batches; producers cannot');
    }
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
      // Compaction keeps every batch's offset range (an emptied run stays as one empty batch), so a
      // follower's copy continues exactly even across compacted batches.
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
    while (this.swap) await this.swap;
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
      // A compact-only topic keeps old segments: compaction, not age or size, decides what goes.
      if (this.config.cleanupPolicy === 'compact') return 0;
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

  /**
   * Log compaction (ADR 0007): keeps only the newest record per key in closed segments that end at or
   * below `cleanableOffset` (the high watermark, so nothing uncommitted decides what survives), drops
   * tombstones older than delete.retention.ms, and keeps every null-key record. Offsets never change:
   * rewritten batches keep their offset range, and consecutive batches that lose every record become one
   * empty batch covering their range, so offsets stay contiguous for followers and recovery. A producer's
   * newest batch keeps its own (possibly empty) batch, so idempotence still recognises a resend.
   * The active segment is never rewritten.
   */
  async compact(cleanableOffset: number): Promise<CompactionResult> {
    const result: CompactionResult = {
      segmentsRewritten: 0,
      recordsRemoved: 0,
      bytesBefore: 0,
      bytesAfter: 0,
    };
    if (this.compacting) return result;
    this.compacting = true;
    try {
      this.ensureOpen();
      const closed: Segment[] = [];
      for (const seg of this.segments.slice(0, -1)) {
        if (seg.nextOffset > cleanableOffset) break;
        closed.push(seg);
      }
      if (closed.length === 0) return result;

      // Pass 1: the newest offset of every key, and each producer's newest batch anywhere in the log.
      const contents = new Map<Segment, Buffer>();
      const keyed = [];
      for (const seg of closed) {
        const data = await seg.readAll();
        contents.set(seg, data);
        for (const { position, size } of scanBatches(data)) {
          const { records } = await decodeRecordBatch(data.subarray(position, position + size), {
            verifyCrc: false,
          });
          keyed.push(...records);
        }
        await yieldToEventLoop();
      }
      const nowMs = this.clock();
      const survivors = new Set(
        selectCompactionRecords(keyed, { deleteRetentionMs: this.config.deleteRetentionMs, nowMs }).map(
          (r) => r.offset,
        ),
      );
      const newestBatchOf = new Map<number, number>();
      for (const seg of this.segments) {
        for await (const h of seg.headers()) {
          if (h.producerId >= 0) newestBatchOf.set(h.producerId, h.baseOffset);
        }
      }

      // Pass 2: rewrite each closed segment that loses anything.
      for (const seg of closed) {
        const data = contents.get(seg)!;
        const parts: Buffer[] = [];
        let removed = 0;
        // A run of batches that lost every record, kept as one empty batch so offsets stay contiguous.
        let emptied: RecordBatchHeader | undefined;
        const flushEmptied = async () => {
          if (emptied) parts.push(await encodeCompactedBatch([], emptied));
          emptied = undefined;
        };
        for (const { position, size, header } of scanBatches(data)) {
          const raw = data.subarray(position, position + size);
          const { records } = await decodeRecordBatch(raw, { verifyCrc: false });
          const kept = records.filter((r) => survivors.has(r.offset));
          removed += records.length - kept.length;
          const producerNewest =
            header.producerId >= 0 && newestBatchOf.get(header.producerId) === header.baseOffset;
          if (kept.length === 0 && !producerNewest) {
            if (emptied && emptied.leaderEpoch === header.leaderEpoch) {
              emptied = {
                ...emptied,
                lastOffsetDelta: nextOffsetAfter(header) - 1 - emptied.baseOffset,
                maxTimestamp: Math.max(emptied.maxTimestamp, header.maxTimestamp),
              };
            } else {
              await flushEmptied();
              emptied = { ...header, producerId: -1, producerEpoch: -1, baseSequence: -1 };
            }
            continue;
          }
          await flushEmptied();
          parts.push(kept.length === records.length ? raw : await encodeCompactedBatch(kept, header));
        }
        await flushEmptied();
        if (removed === 0) continue;
        const rewritten = Buffer.concat(parts);
        if (await this.replaceSegment(seg, rewritten)) {
          result.segmentsRewritten += 1;
          result.recordsRemoved += removed;
          result.bytesBefore += data.length;
          result.bytesAfter += rewritten.length;
        }
        await yieldToEventLoop();
      }
      if (result.segmentsRewritten > 0) {
        await this.queue.run(() => this.rebuildProducerState());
        this.logger?.info({ dir: this.dir, ...result }, 'compacted log');
      }
      return result;
    } finally {
      this.compacting = false;
    }
  }

  /**
   * Swaps a closed segment's files for `data`, written to a temporary file first. Appends wait in the
   * queue and reads wait on `swap`, so nobody sees the segment half replaced; a crash leaves either the
   * old file or the new one, plus a stray .tmp file that open removes. Returns false if the segment went
   * away meanwhile (retention or truncation).
   */
  private async replaceSegment(old: Segment, data: Buffer): Promise<boolean> {
    const stem = join(this.dir, segmentFileStem(old.baseOffset));
    const tmp = `${stem}.log.tmp`;
    await writeFile(tmp, data, { flush: true });
    return this.queue.run(async () => {
      const at = this.segments.indexOf(old);
      if (at < 0 || at === this.segments.length - 1 || this.closed) {
        await rm(tmp, { force: true });
        return false;
      }
      let done!: () => void;
      this.swap = new Promise<void>((resolve) => (done = resolve));
      try {
        await old.close(); // waits for reads already in progress
        await rm(`${stem}.index`, { force: true }); // rebuilt from the new file on open
        await rename(tmp, `${stem}.log`);
        const { segment } = await Segment.open(this.dir, old.baseOffset, {
          indexIntervalBytes: this.config.indexIntervalBytes,
          recover: false,
          active: false,
          nextBaseOffset: (this.segments[at + 1] as Segment).baseOffset,
          createdAtMs: old.createdAtMs,
        });
        this.segments[at] = segment;
        return true;
      } finally {
        this.swap = undefined;
        done();
      }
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

/** Lets other work run between batches of a long compaction pass. */
const yieldToEventLoop = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));
