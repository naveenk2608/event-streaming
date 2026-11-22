import { readdir } from 'node:fs/promises';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { decodeRecordBatchSync, readBatchHeader, scanBatches } from '@tributary/protocol';
import { NonContiguousAppendError, OffsetOutOfRangeError, PartitionLog } from '@tributary/storage';
import { FakeClock, makeBatch, tempDir } from './helpers.js';

describe('PartitionLog', () => {
  let dir: { path: string; cleanup: () => Promise<void> };
  let log: PartitionLog | undefined;

  beforeEach(async () => {
    dir = await tempDir();
  });
  afterEach(async () => {
    await log?.close();
    log = undefined;
    await dir.cleanup();
  });

  const offsetsIn = (buf: Buffer): number[][] =>
    [...scanBatches(buf)].map((b) => [b.header.baseOffset, b.header.baseOffset + b.header.lastOffsetDelta]);

  it('stamps contiguous offsets and the leader epoch, and advances the LEO', async () => {
    log = await PartitionLog.open(dir.path);
    expect(log.logEndOffset).toBe(0);
    const a = await log.appendAsLeader(makeBatch(3), 5);
    const b = await log.appendAsLeader(makeBatch(2), 5);
    expect([a.baseOffset, a.lastOffset, b.baseOffset, b.lastOffset, b.logEndOffset]).toEqual([0, 2, 3, 4, 5]);
    const { records } = await log.read(0, { maxBytes: 1 << 20 });
    expect(offsetsIn(records)).toEqual([
      [0, 2],
      [3, 4],
    ]);
    expect(readBatchHeader(records).leaderEpoch).toBe(5);
    expect(
      decodeRecordBatchSync(records.subarray(0, readBatchHeader(records).batchLength + 12)).records[2]
        ?.offset,
    ).toBe(2);
    expect(log.epochs.entries()).toEqual([{ epoch: 5, startOffset: 0 }]);
  });

  it('returns the whole batch containing a mid-batch offset', async () => {
    log = await PartitionLog.open(dir.path);
    await log.appendAsLeader(makeBatch(10), 0);
    await log.appendAsLeader(makeBatch(10), 0);
    expect(offsetsIn((await log.read(14, { maxBytes: 1 << 20 })).records)).toEqual([[10, 19]]);
  });

  it('caps reads at maxBytes but always returns at least one batch', async () => {
    log = await PartitionLog.open(dir.path);
    const size = makeBatch(5).length;
    for (let i = 0; i < 4; i++) await log.appendAsLeader(makeBatch(5), 0);
    expect(offsetsIn((await log.read(0, { maxBytes: 1 })).records)).toEqual([[0, 4]]);
    expect(offsetsIn((await log.read(0, { maxBytes: size * 2 + 1 })).records)).toEqual([
      [0, 4],
      [5, 9],
    ]);
  });

  it('never returns batches past maxOffset, the high watermark for consumers', async () => {
    log = await PartitionLog.open(dir.path);
    for (let i = 0; i < 3; i++) await log.appendAsLeader(makeBatch(5), 0);
    expect(offsetsIn((await log.read(0, { maxBytes: 1 << 20, maxOffset: 10 })).records)).toEqual([
      [0, 4],
      [5, 9],
    ]);
    expect((await log.read(10, { maxBytes: 1 << 20, maxOffset: 10 })).records.length).toBe(0);
  });

  it('rejects offsets outside [logStartOffset, LEO] and returns nothing at the LEO', async () => {
    log = await PartitionLog.open(dir.path);
    await log.appendAsLeader(makeBatch(2), 0);
    await expect(log.read(3, { maxBytes: 100 })).rejects.toBeInstanceOf(OffsetOutOfRangeError);
    await expect(log.read(-1, { maxBytes: 100 })).rejects.toBeInstanceOf(OffsetOutOfRangeError);
    expect((await log.read(2, { maxBytes: 100 })).records.length).toBe(0);
  });

  it('rolls segments at segment.bytes, names files by base offset, and reads across them', async () => {
    const batchSize = makeBatch(4).length;
    log = await PartitionLog.open(dir.path, { config: { segmentBytes: batchSize * 3 } });
    for (let i = 0; i < 10; i++) await log.appendAsLeader(makeBatch(4), 0);
    expect(log.segmentInfo.map((s) => s.baseOffset)).toEqual([0, 12, 24, 36]);
    const files = (await readdir(dir.path)).filter((f) => f.endsWith('.log'));
    expect(files).toEqual([
      '00000000000000000000.log',
      '00000000000000000012.log',
      '00000000000000000024.log',
      '00000000000000000036.log',
    ]);
    let offset = 0;
    const seen: number[][] = [];
    while (offset < log.logEndOffset) {
      const { records } = await log.read(offset, { maxBytes: 1 << 20 });
      const batches = offsetsIn(records);
      seen.push(...batches);
      offset = (batches[batches.length - 1]?.[1] ?? offset) + 1;
    }
    expect(seen).toHaveLength(10);
    expect(seen[9]).toEqual([36, 39]);
  });

  it('rolls the active segment once it reaches segment.ms', async () => {
    const clock = new FakeClock();
    log = await PartitionLog.open(dir.path, { config: { segmentMs: 60_000 }, clock: clock.now });
    await log.appendAsLeader(makeBatch(1), 0);
    clock.advance(59_999);
    await log.appendAsLeader(makeBatch(1), 0);
    expect(log.segmentInfo).toHaveLength(1);
    clock.advance(1);
    await log.appendAsLeader(makeBatch(1), 0);
    expect(log.segmentInfo.map((s) => s.baseOffset)).toEqual([0, 2]);
  });

  it('adds sparse index entries every index.interval.bytes and uses them for lookups', async () => {
    const batchSize = makeBatch(2).length;
    log = await PartitionLog.open(dir.path, { config: { indexIntervalBytes: batchSize * 2 } });
    for (let i = 0; i < 20; i++) await log.appendAsLeader(makeBatch(2), 0);
    await log.close();
    log = await PartitionLog.open(dir.path, { config: { indexIntervalBytes: batchSize * 2 } });
    for (let target = 0; target < 40; target += 3) {
      const { records } = await log.read(target, { maxBytes: 1 });
      const [first] = offsetsIn(records);
      expect(first?.[0]).toBeLessThanOrEqual(target);
      expect(first?.[1]).toBeGreaterThanOrEqual(target);
    }
    const indexFiles = (await readdir(dir.path)).filter((f) => f.endsWith('.index'));
    expect(indexFiles).toEqual(['00000000000000000000.index']);
  });

  it('appends follower batches only when they continue the log exactly', async () => {
    log = await PartitionLog.open(dir.path);
    const leaderBatch = makeBatch(3);
    const leader = await PartitionLog.open(`${dir.path}/leader`);
    await leader.appendAsLeader(leaderBatch, 2);
    const copy = (await leader.read(0, { maxBytes: 1 << 20 })).records;
    await leader.close();

    const result = await log.appendAsFollower(Buffer.from(copy));
    expect(result).toMatchObject({ baseOffset: 0, lastOffset: 2, logEndOffset: 3 });
    expect(log.epochs.latest()).toEqual({ epoch: 2, startOffset: 0 });
    await expect(log.appendAsFollower(Buffer.from(copy))).rejects.toBeInstanceOf(NonContiguousAppendError);
  });

  it('truncates to an offset, removing whole batches, across segments', async () => {
    const batchSize = makeBatch(5).length;
    log = await PartitionLog.open(dir.path, { config: { segmentBytes: batchSize * 2 } });
    for (let epoch = 0; epoch < 6; epoch++) await log.appendAsLeader(makeBatch(5), epoch);
    expect(log.segmentInfo.map((s) => s.baseOffset)).toEqual([0, 10, 20]);

    await log.truncateTo(17); // inside the batch [15, 19]: that batch goes too
    expect(log.logEndOffset).toBe(15);
    expect(log.segmentInfo.map((s) => s.baseOffset)).toEqual([0, 10]);
    expect(log.epochs.entries().map((e) => e.epoch)).toEqual([0, 1, 2]);

    const next = await log.appendAsLeader(makeBatch(1), 9);
    expect(next.baseOffset).toBe(15);
    expect(offsetsIn((await log.read(10, { maxBytes: 1 << 20 })).records)).toEqual([
      [10, 14],
      [15, 15],
    ]);

    await log.truncateTo(0);
    expect(log.logEndOffset).toBe(0);
    expect(log.segmentInfo).toEqual([{ baseOffset: 0, nextOffset: 0, size: 0 }]);
    expect(log.epochs.entries()).toEqual([]);
  });

  it('reopens with the same LEO and identical bytes', async () => {
    log = await PartitionLog.open(dir.path);
    for (let i = 0; i < 5; i++) await log.appendAsLeader(makeBatch(3, `b${i}`), 1);
    const before = (await log.read(0, { maxBytes: 1 << 20 })).records;
    await log.close();
    log = await PartitionLog.open(dir.path);
    expect(log.logEndOffset).toBe(15);
    expect((await log.read(0, { maxBytes: 1 << 20 })).records.equals(before)).toBe(true);
  });

  it('serialises concurrent appends so offsets never collide', async () => {
    log = await PartitionLog.open(dir.path);
    const results = await Promise.all(Array.from({ length: 50 }, () => log!.appendAsLeader(makeBatch(2), 0)));
    expect(results.map((r) => r.baseOffset).sort((a, b) => a - b)).toEqual(
      Array.from({ length: 50 }, (_, i) => i * 2),
    );
    expect(log.logEndOffset).toBe(100);
  });

  it('flushes after every append when flush.ms is 0', async () => {
    log = await PartitionLog.open(dir.path, { config: { flushMs: 0 } });
    await log.appendAsLeader(makeBatch(1), 0);
    // A dirty segment would be flushed again on close; with flush.ms 0 there is nothing pending.
    expect((log as unknown as { active: { isDirty: boolean } }).active.isDirty).toBe(false);
  });
});

describe('PartitionLog.truncateFullyAndStartAt', () => {
  it('drops everything and continues from the new start offset', async () => {
    const dir = await tempDir();
    const log = await PartitionLog.open(dir.path);
    try {
      for (let i = 0; i < 3; i++) await log.appendAsLeader(makeBatch(2), 1);
      await log.truncateFullyAndStartAt(500);
      expect([log.logStartOffset, log.logEndOffset]).toEqual([500, 500]);
      expect(log.epochs.entries()).toEqual([]);
      const next = await log.appendAsLeader(makeBatch(1), 2);
      expect(next.baseOffset).toBe(500);
      await expect(log.read(0, { maxBytes: 100 })).rejects.toBeInstanceOf(OffsetOutOfRangeError);
    } finally {
      await log.close();
      await dir.cleanup();
    }
  });
});
