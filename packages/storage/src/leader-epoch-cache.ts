import { open, readFile, rename } from 'node:fs/promises';

export const LEADER_EPOCH_CHECKPOINT_FILE = 'leader-epoch-checkpoint';
const FORMAT_VERSION = 0;

export interface EpochEntry {
  epoch: number;
  startOffset: number;
}

export interface EpochEndOffset {
  /** The largest known epoch at or below the requested one; -1 when there is none. */
  epoch: number;
  /** Where that epoch's offsets end: the next epoch's start, or the log end for the latest epoch. */
  endOffset: number;
}

/**
 * The (leader epoch, start offset) pairs of one partition, persisted in `leader-epoch-checkpoint`.
 * Replication uses it to truncate safely after a failover (OffsetsForLeaderEpoch).
 *
 * File format, one item per line: format version, entry count, then `epoch startOffset` per entry.
 */
export class LeaderEpochCache {
  private constructor(
    private readonly path: string,
    private list: EpochEntry[],
  ) {}

  static async open(path: string): Promise<LeaderEpochCache> {
    let text: string;
    try {
      text = await readFile(path, 'utf8');
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
      return new LeaderEpochCache(path, []);
    }
    const lines = text.split('\n').filter((l) => l.trim().length > 0);
    const version = Number(lines[0]);
    const count = Number(lines[1]);
    if (version !== FORMAT_VERSION || !Number.isInteger(count) || lines.length !== count + 2) {
      throw new Error(`Malformed ${path}: expected version ${FORMAT_VERSION} and ${count} entries`);
    }
    const list = lines.slice(2).map((line) => {
      const [epoch, startOffset] = line.trim().split(/\s+/).map(Number);
      if (!Number.isInteger(epoch) || !Number.isInteger(startOffset)) {
        throw new Error(`Malformed line "${line}" in ${path}`);
      }
      return { epoch: epoch as number, startOffset: startOffset as number };
    });
    return new LeaderEpochCache(path, list);
  }

  entries(): readonly EpochEntry[] {
    return this.list;
  }

  latest(): EpochEntry | undefined {
    return this.list[this.list.length - 1];
  }

  /** Records that `epoch` starts at `startOffset`. Ignores unset (-1) and already-known epochs. */
  async assign(epoch: number, startOffset: number): Promise<void> {
    if (epoch < 0) return;
    const latest = this.latest();
    if (latest && epoch <= latest.epoch) {
      if (epoch < latest.epoch) {
        throw new RangeError(`Leader epoch ${epoch} is older than the latest epoch ${latest.epoch}`);
      }
      return;
    }
    if (latest && startOffset < latest.startOffset) {
      throw new RangeError(`Epoch ${epoch} starts at ${startOffset}, before epoch ${latest.epoch}`);
    }
    this.list.push({ epoch, startOffset });
    await this.persist();
  }

  /** The end offset of the largest epoch at or below `epoch`; see EpochEndOffset. */
  endOffsetFor(epoch: number, logEndOffset: number): EpochEndOffset {
    let found = -1;
    for (let i = 0; i < this.list.length; i++) {
      if ((this.list[i] as EpochEntry).epoch <= epoch) found = i;
    }
    if (found === -1) return { epoch: -1, endOffset: -1 };
    const next = this.list[found + 1];
    return {
      epoch: (this.list[found] as EpochEntry).epoch,
      endOffset: next ? next.startOffset : logEndOffset,
    };
  }

  /** After the log is truncated to `endOffset`, forget epochs that started at or after it. */
  async truncateFromEnd(endOffset: number): Promise<void> {
    const kept = this.list.filter((e) => e.startOffset < endOffset);
    if (kept.length === this.list.length) return;
    this.list = kept;
    await this.persist();
  }

  /** After retention moves the log start to `startOffset`, drop epochs entirely below it. */
  async truncateFromStart(startOffset: number): Promise<void> {
    let firstKept = 0;
    while (
      firstKept + 1 < this.list.length &&
      (this.list[firstKept + 1] as EpochEntry).startOffset <= startOffset
    ) {
      firstKept += 1;
    }
    const kept = this.list.slice(firstKept);
    const head = kept[0];
    if (head && head.startOffset < startOffset) kept[0] = { epoch: head.epoch, startOffset };
    if (
      kept.length === this.list.length &&
      kept.every((e, i) => e.startOffset === (this.list[i] as EpochEntry).startOffset)
    ) {
      return;
    }
    this.list = kept;
    await this.persist();
  }

  /** Writes a temp file, fsyncs it and renames it over the checkpoint, so a crash never leaves half a file. */
  private async persist(): Promise<void> {
    const body = [
      String(FORMAT_VERSION),
      String(this.list.length),
      ...this.list.map((e) => `${e.epoch} ${e.startOffset}`),
    ]
      .join('\n')
      .concat('\n');
    const tmp = `${this.path}.tmp`;
    const handle = await open(tmp, 'w');
    try {
      await handle.writeFile(body, 'utf8');
      await handle.sync();
    } finally {
      await handle.close();
    }
    await rename(tmp, this.path);
  }
}
