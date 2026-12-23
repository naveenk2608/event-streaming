import { constants } from 'node:fs';
import { open, readFile, rm, type FileHandle } from 'node:fs/promises';
import { join } from 'node:path';
import {
  BATCH_HEADER_SIZE,
  batchSizeAt,
  CorruptRecordBatchError,
  nextOffsetAfter,
  readBatchHeader,
  validateBatch,
  type RecordBatchHeader,
} from '@tributary/protocol';
import { OffsetIndex, type IndexEntry } from './offset-index.js';

/** Read-write, created if missing. Not append mode: Windows cannot truncate files opened for append. */
export const READ_WRITE_CREATE = constants.O_RDWR | constants.O_CREAT;

/** Segment files are named by their first offset, zero-padded to 20 digits. */
export function segmentFileStem(baseOffset: number): string {
  return String(baseOffset).padStart(20, '0');
}

export function parseSegmentFileName(name: string): number | undefined {
  const m = /^(\d{20})\.log$/.exec(name);
  return m ? Number(m[1]) : undefined;
}

export interface SegmentOpenOptions {
  indexIntervalBytes: number;
  /** Scan every batch, check lengths and CRCs, truncate at the first bad one and rebuild the index. */
  recover: boolean;
  /** The newest segment: its end offset must be found by reading it. */
  active: boolean;
  /** For closed segments, the next segment's base offset, which is where this one ends. */
  nextBaseOffset?: number;
  createdAtMs: number;
}

export interface RecoveryReport {
  validBytes: number;
  truncatedBytes: number;
  batches: number;
}

export interface SegmentAppendInfo {
  position: number;
  header: RecordBatchHeader;
}

/**
 * One segment: `<base>.log` holding record batches back to back and `<base>.index` mapping offsets to
 * byte positions. Bytes are never rewritten once written; only truncation shortens the file.
 */
export class Segment {
  /** Bytes of complete batches in the log file. Reads never go past this. */
  size = 0;
  /** The offset after the last batch in this segment; equals baseOffset when empty. */
  nextOffset: number;
  /** Largest batch maxTimestamp seen, or undefined until computed. */
  private maxTimestampValue: number | undefined;
  private bytesSinceIndexEntry = 0;
  private dirty = false;
  private readers = 0;
  private idleWaiters: Array<() => void> = [];
  closed = false;

  private constructor(
    readonly dir: string,
    readonly baseOffset: number,
    private readonly log: FileHandle,
    readonly index: OffsetIndex,
    private readonly indexIntervalBytes: number,
    readonly createdAtMs: number,
  ) {
    this.nextOffset = baseOffset;
  }

  get logPath(): string {
    return join(this.dir, `${segmentFileStem(this.baseOffset)}.log`);
  }

  get isDirty(): boolean {
    return this.dirty;
  }

  static async create(
    dir: string,
    baseOffset: number,
    indexIntervalBytes: number,
    createdAtMs: number,
  ): Promise<Segment> {
    const stem = segmentFileStem(baseOffset);
    const log = await open(join(dir, `${stem}.log`), READ_WRITE_CREATE);
    await log.truncate(0);
    const { index } = await OffsetIndex.open(join(dir, `${stem}.index`), baseOffset);
    await index.reset([]);
    const seg = new Segment(dir, baseOffset, log, index, indexIntervalBytes, createdAtMs);
    seg.maxTimestampValue = -1;
    return seg;
  }

  /** Opens an existing segment. Returns a recovery report when `recover` was requested. */
  static async open(
    dir: string,
    baseOffset: number,
    options: SegmentOpenOptions,
  ): Promise<{ segment: Segment; recovery?: RecoveryReport }> {
    const stem = segmentFileStem(baseOffset);
    const log = await open(join(dir, `${stem}.log`), READ_WRITE_CREATE);
    const { index, valid } = await OffsetIndex.open(join(dir, `${stem}.index`), baseOffset);
    const seg = new Segment(dir, baseOffset, log, index, options.indexIntervalBytes, options.createdAtMs);
    seg.size = (await log.stat()).size;

    if (options.recover) {
      const recovery = await seg.recover();
      return { segment: seg, recovery };
    }
    if (!valid || options.active) {
      // Active segments need their end offset; a missing or damaged index needs rebuilding. Both read the
      // file once without CRC checks (closed segments were fsynced when they rolled).
      await seg.rescan(!valid);
      // A closed segment ends where the next one starts, even when compaction removed its last batches.
      if (!options.active && options.nextBaseOffset !== undefined) seg.nextOffset = options.nextBaseOffset;
    } else {
      seg.nextOffset = options.nextBaseOffset ?? baseOffset;
      const last = index.last;
      seg.bytesSinceIndexEntry = last ? seg.size - last.position : seg.size;
    }
    return { segment: seg };
  }

  /** Reads the whole file, walks batch headers, and sets nextOffset, maxTimestamp and optionally the index. */
  private async rescan(rebuildIndex: boolean): Promise<void> {
    const data = await readFile(this.logPath);
    const entries: IndexEntry[] = [];
    let position = 0;
    let sinceEntry = 0;
    let next = this.baseOffset;
    let maxTs = -1;
    while (position < data.length) {
      const size = batchSizeAt(data, position);
      if (size === undefined || size < BATCH_HEADER_SIZE || position + size > data.length) break;
      const header = readBatchHeader(data, position);
      if (rebuildIndex && sinceEntry >= this.indexIntervalBytes && position > 0) {
        entries.push({ offset: header.baseOffset, position });
        sinceEntry = 0;
      }
      sinceEntry += size;
      next = nextOffsetAfter(header);
      if (header.maxTimestamp > maxTs) maxTs = header.maxTimestamp;
      position += size;
    }
    if (rebuildIndex) {
      await this.index.reset(entries);
      this.bytesSinceIndexEntry = sinceEntry;
    } else {
      const last = this.index.last;
      this.bytesSinceIndexEntry = last ? position - last.position : position;
    }
    this.nextOffset = next;
    this.maxTimestampValue = maxTs;
    if (position < this.size) {
      // A partial batch at the end: only possible without a clean shutdown, but never expose it.
      await this.log.truncate(position);
      this.size = position;
    }
  }

  /**
   * Crash recovery: checks every batch's length, CRC and offset continuity, truncates the file at the
   * first torn or corrupt batch, and rebuilds the index from the scan.
   */
  private async recover(): Promise<RecoveryReport> {
    const data = await readFile(this.logPath);
    const entries: IndexEntry[] = [];
    let position = 0;
    let sinceEntry = 0;
    let next = this.baseOffset;
    let maxTs = -1;
    let batches = 0;
    while (position < data.length) {
      const size = batchSizeAt(data, position);
      if (size === undefined || size < BATCH_HEADER_SIZE || position + size > data.length) break;
      let header: RecordBatchHeader;
      try {
        header = validateBatch(data.subarray(position, position + size));
      } catch (err) {
        if (err instanceof CorruptRecordBatchError) break;
        throw err;
      }
      if (batches > 0 && header.baseOffset !== next) break;
      if (batches === 0 && header.baseOffset < this.baseOffset) break;
      if (sinceEntry >= this.indexIntervalBytes && position > 0) {
        entries.push({ offset: header.baseOffset, position });
        sinceEntry = 0;
      }
      sinceEntry += size;
      next = nextOffsetAfter(header);
      if (header.maxTimestamp > maxTs) maxTs = header.maxTimestamp;
      position += size;
      batches += 1;
    }
    const truncatedBytes = data.length - position;
    if (truncatedBytes > 0) await this.log.truncate(position);
    await this.index.reset(entries);
    this.size = position;
    this.nextOffset = next;
    this.maxTimestampValue = maxTs;
    this.bytesSinceIndexEntry = sinceEntry;
    return { validBytes: position, truncatedBytes, batches };
  }

  /** Appends one validated batch whose offsets are already final. */
  async append(batch: Buffer, header: RecordBatchHeader): Promise<SegmentAppendInfo> {
    const position = this.size;
    if (this.bytesSinceIndexEntry >= this.indexIntervalBytes && position > 0) {
      await this.index.append(header.baseOffset, position);
      this.bytesSinceIndexEntry = 0;
    }
    let written = 0;
    while (written < batch.length) {
      const { bytesWritten } = await this.log.write(
        batch,
        written,
        batch.length - written,
        position + written,
      );
      written += bytesWritten;
    }
    this.size += batch.length;
    this.bytesSinceIndexEntry += batch.length;
    this.nextOffset = nextOffsetAfter(header);
    if (this.maxTimestampValue !== undefined && header.maxTimestamp > this.maxTimestampValue) {
      this.maxTimestampValue = header.maxTimestamp;
    }
    this.dirty = true;
    return { position, header };
  }

  /** The newest record timestamp in the segment, scanning the file the first time it is needed. */
  async maxTimestamp(): Promise<number> {
    if (this.maxTimestampValue === undefined) {
      const data = await this.readRange(0, this.size);
      let maxTs = -1;
      let position = 0;
      while (position < data.length) {
        const size = batchSizeAt(data, position);
        if (size === undefined || position + size > data.length) break;
        const ts = readBatchHeader(data, position).maxTimestamp;
        if (ts > maxTs) maxTs = ts;
        position += size;
      }
      this.maxTimestampValue = maxTs;
    }
    return this.maxTimestampValue;
  }

  /**
   * Every batch header in the segment, in order. The file is read in chunks of `chunkBytes` and a batch's
   * records are skipped, so a large segment neither fills memory nor holds the event loop.
   */
  async *headers(chunkBytes = 1024 * 1024): AsyncGenerator<RecordBatchHeader> {
    let position = 0;
    while (position + BATCH_HEADER_SIZE <= this.size) {
      const chunk = await this.readRange(
        position,
        Math.min(Math.max(chunkBytes, BATCH_HEADER_SIZE), this.size - position),
      );
      let p = 0;
      while (p + BATCH_HEADER_SIZE <= chunk.length) {
        const size = batchSizeAt(chunk, p) as number;
        if (size < BATCH_HEADER_SIZE) return; // never written by append; stop rather than loop
        yield readBatchHeader(chunk, p);
        p += size; // may land past this chunk: the next read starts at the following batch
      }
      if (p === 0) return; // fewer than a header's bytes left
      position += p;
    }
  }

  /** Every byte of the segment's complete batches, for compaction (closed segments only). */
  async readAll(): Promise<Buffer> {
    this.readers += 1;
    try {
      return await this.readRange(0, this.size);
    } finally {
      this.readers -= 1;
      if (this.readers === 0) for (const wake of this.idleWaiters.splice(0)) wake();
    }
  }

  private async readRange(position: number, length: number): Promise<Buffer> {
    const buf = Buffer.allocUnsafe(length);
    let read = 0;
    while (read < length) {
      const { bytesRead } = await this.log.read(buf, read, length - read, position + read);
      if (bytesRead === 0) break;
      read += bytesRead;
    }
    return read === length ? buf : buf.subarray(0, read);
  }

  private async headerAt(position: number): Promise<RecordBatchHeader> {
    return readBatchHeader(await this.readRange(position, BATCH_HEADER_SIZE));
  }

  /**
   * Finds the batch containing `offset` (or the first batch after it) and returns its position and
   * header, or undefined when the segment has nothing at or after `offset`.
   */
  async locate(offset: number): Promise<SegmentAppendInfo | undefined> {
    let position = this.index.lookup(offset).position;
    const end = this.size;
    while (position + BATCH_HEADER_SIZE <= end) {
      const header = await this.headerAt(position);
      if (nextOffsetAfter(header) > offset) return { position, header };
      position += 12 + header.batchLength;
    }
    return undefined;
  }

  /**
   * Returns whole batches starting with the one that contains `offset`, up to `maxBytes` but always at
   * least one, and only batches that end at or before `maxOffset`.
   */
  async read(offset: number, maxBytes: number, maxOffset: number): Promise<Buffer> {
    this.readers += 1;
    try {
      const start = await this.locate(offset);
      if (!start || nextOffsetAfter(start.header) > maxOffset) return Buffer.alloc(0);
      const firstSize = 12 + start.header.batchLength;
      const length = Math.min(Math.max(maxBytes, firstSize), this.size - start.position);
      const data = await this.readRange(start.position, length);
      let end = 0;
      while (end < data.length) {
        const size = batchSizeAt(data, end);
        if (size === undefined || end + size > data.length) break;
        if (end > 0 && end + size > maxBytes) break;
        if (nextOffsetAfter(readBatchHeader(data, end)) > maxOffset) break;
        end += size;
      }
      return data.subarray(0, end);
    } finally {
      this.readers -= 1;
      if (this.readers === 0) for (const wake of this.idleWaiters.splice(0)) wake();
    }
  }

  /**
   * Removes every batch holding an offset at or after `offset`. A batch that straddles `offset` goes too,
   * because batches are never split, so the new end can be below `offset`. Returns the new nextOffset.
   */
  async truncateTo(offset: number): Promise<number> {
    const hit = await this.locate(offset);
    if (!hit) return this.nextOffset;
    const cut = hit.position;
    const newNext = hit.header.baseOffset;
    await this.log.truncate(cut);
    await this.index.truncateToPosition(cut);
    this.size = cut;
    this.nextOffset = newNext;
    this.maxTimestampValue = undefined;
    const last = this.index.last;
    this.bytesSinceIndexEntry = last ? cut - last.position : cut;
    this.dirty = true;
    return newNext;
  }

  async flush(): Promise<void> {
    if (!this.dirty) return;
    this.dirty = false;
    await this.log.datasync();
    await this.index.flush();
  }

  private async whenIdle(): Promise<void> {
    if (this.readers === 0) return;
    await new Promise<void>((resolve) => this.idleWaiters.push(resolve));
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await this.whenIdle();
    await this.log.close();
    await this.index.close();
  }

  /** Closes the files once in-flight reads finish, then deletes both. */
  async delete(): Promise<void> {
    await this.close();
    await rm(this.logPath, { force: true });
    await rm(this.index.path, { force: true });
  }
}
