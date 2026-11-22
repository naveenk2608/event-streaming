import { constants } from 'node:fs';
import { open, readFile, rm, type FileHandle } from 'node:fs/promises';

/** Each entry: offset relative to the segment base (int32), then file position (int32). */
export const INDEX_ENTRY_SIZE = 8;

export interface IndexEntry {
  offset: number;
  position: number;
}

/**
 * The sparse offset index of one segment. It lives in memory as a Buffer, so lookups never touch disk,
 * and every new entry is appended to its file.
 */
export class OffsetIndex {
  private buf: Buffer;
  private count = 0;

  private constructor(
    readonly path: string,
    readonly baseOffset: number,
    private handle: FileHandle,
    initial: Buffer,
  ) {
    this.buf = Buffer.alloc(Math.max(initial.length, 64 * INDEX_ENTRY_SIZE));
    initial.copy(this.buf);
    this.count = initial.length / INDEX_ENTRY_SIZE;
  }

  /**
   * Opens (or creates) the index file. Returns `valid: false` when the file is missing, has a partial
   * entry or is not strictly increasing; the caller then rebuilds it from the log.
   */
  static async open(path: string, baseOffset: number): Promise<{ index: OffsetIndex; valid: boolean }> {
    let contents: Buffer;
    let existed = true;
    try {
      contents = await readFile(path);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
      contents = Buffer.alloc(0);
      existed = false;
    }
    let valid = existed && contents.length % INDEX_ENTRY_SIZE === 0;
    if (valid) {
      for (let i = 1; i < contents.length / INDEX_ENTRY_SIZE; i++) {
        const prevOff = contents.readInt32BE((i - 1) * INDEX_ENTRY_SIZE);
        const prevPos = contents.readInt32BE((i - 1) * INDEX_ENTRY_SIZE + 4);
        if (
          contents.readInt32BE(i * INDEX_ENTRY_SIZE) <= prevOff ||
          contents.readInt32BE(i * INDEX_ENTRY_SIZE + 4) <= prevPos
        ) {
          valid = false;
          break;
        }
      }
    }
    const handle = await open(path, constants.O_RDWR | constants.O_CREAT);
    const index = new OffsetIndex(path, baseOffset, handle, valid ? contents : Buffer.alloc(0));
    if (!valid && contents.length > 0) await handle.truncate(0);
    return { index, valid };
  }

  get entries(): number {
    return this.count;
  }

  /** The last entry, or undefined when the index is empty. */
  get last(): IndexEntry | undefined {
    return this.count === 0 ? undefined : this.entryAt(this.count - 1);
  }

  private entryAt(i: number): IndexEntry {
    return {
      offset: this.baseOffset + this.buf.readInt32BE(i * INDEX_ENTRY_SIZE),
      position: this.buf.readInt32BE(i * INDEX_ENTRY_SIZE + 4),
    };
  }

  /** The last entry at or below `offset`, or the segment start when there is none. */
  lookup(offset: number): IndexEntry {
    const rel = offset - this.baseOffset;
    let lo = 0;
    let hi = this.count - 1;
    let found = -1;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      if (this.buf.readInt32BE(mid * INDEX_ENTRY_SIZE) <= rel) {
        found = mid;
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }
    return found === -1 ? { offset: this.baseOffset, position: 0 } : this.entryAt(found);
  }

  /** Adds an entry; offsets and positions must strictly increase. */
  async append(offset: number, position: number): Promise<void> {
    const rel = offset - this.baseOffset;
    if (rel < 0 || rel > 0x7fffffff || position > 0x7fffffff) {
      throw new RangeError(`Index entry (${offset}, ${position}) does not fit segment ${this.baseOffset}`);
    }
    const last = this.last;
    if (last && (offset <= last.offset || position <= last.position)) {
      throw new RangeError(
        `Index entry (${offset}, ${position}) does not follow (${last.offset}, ${last.position})`,
      );
    }
    if ((this.count + 1) * INDEX_ENTRY_SIZE > this.buf.length) {
      const next = Buffer.alloc(this.buf.length * 2);
      this.buf.copy(next, 0, 0, this.count * INDEX_ENTRY_SIZE);
      this.buf = next;
    }
    const at = this.count * INDEX_ENTRY_SIZE;
    this.buf.writeInt32BE(rel, at);
    this.buf.writeInt32BE(position, at + 4);
    this.count += 1;
    await this.handle.write(this.buf, at, INDEX_ENTRY_SIZE, at);
  }

  /** Drops every entry at or after file position `position`. */
  async truncateToPosition(position: number): Promise<void> {
    let keep = this.count;
    while (keep > 0 && this.buf.readInt32BE((keep - 1) * INDEX_ENTRY_SIZE + 4) >= position) keep -= 1;
    if (keep === this.count) return;
    this.count = keep;
    await this.handle.truncate(keep * INDEX_ENTRY_SIZE);
  }

  /** Replaces all entries, used when rebuilding the index from the log. */
  async reset(entries: readonly IndexEntry[]): Promise<void> {
    this.count = 0;
    await this.handle.truncate(0);
    for (const e of entries) await this.append(e.offset, e.position);
  }

  async flush(): Promise<void> {
    await this.handle.datasync();
  }

  async close(): Promise<void> {
    await this.handle.close();
  }

  async delete(): Promise<void> {
    await this.close();
    await rm(this.path, { force: true });
  }
}
