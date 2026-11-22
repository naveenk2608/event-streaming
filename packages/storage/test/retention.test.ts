import { readdir } from 'node:fs/promises';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { OffsetOutOfRangeError, PartitionLog } from '@tributary/storage';
import { FakeClock, makeBatch, tempDir } from './helpers.js';

const DAY = 24 * 60 * 60 * 1000;

describe('retention', () => {
  let dir: { path: string; cleanup: () => Promise<void> };
  let log: PartitionLog | undefined;
  const batchSize = makeBatch(2, 'xx').length; // every tag below is two characters

  beforeEach(async () => {
    dir = await tempDir('trib-retention-');
  });
  afterEach(async () => {
    await log?.close();
    log = undefined;
    await dir.cleanup();
  });

  it('deletes closed segments older than retention.ms but never the active one', async () => {
    const clock = new FakeClock(10 * DAY);
    log = await PartitionLog.open(dir.path, {
      config: { segmentBytes: batchSize * 2, retentionMs: DAY },
      clock: clock.now,
    });
    // Every record timestamp is 1 day after the epoch: far older than retention.ms at day 10.
    for (let i = 0; i < 7; i++) await log.appendAsLeader(makeBatch(2, `t${i}`, DAY), 0);
    expect(log.segmentInfo.map((s) => s.baseOffset)).toEqual([0, 4, 8, 12]);

    expect(await log.deleteRetainedSegments()).toBe(3);
    expect(log.segmentInfo.map((s) => s.baseOffset)).toEqual([12]);
    expect(log.logStartOffset).toBe(12);
    expect(log.logEndOffset).toBe(14);
    expect((await readdir(dir.path)).filter((f) => f.endsWith('.log'))).toEqual(['00000000000000000012.log']);
    await expect(log.read(3, { maxBytes: 1000 })).rejects.toBeInstanceOf(OffsetOutOfRangeError);
    expect((await log.read(12, { maxBytes: 1000 })).records.length).toBe(batchSize);

    // Even far in the future the active segment survives.
    clock.advance(365 * DAY);
    expect(await log.deleteRetainedSegments()).toBe(0);
    expect(log.segmentInfo).toHaveLength(1);
  });

  it('deletes only a prefix: a fresh segment protects the newer ones behind it', async () => {
    const clock = new FakeClock(10 * DAY);
    log = await PartitionLog.open(dir.path, {
      config: { segmentBytes: batchSize * 2, retentionMs: DAY },
      clock: clock.now,
    });
    const stamps = [DAY, DAY, 10 * DAY, 10 * DAY, DAY, DAY, 10 * DAY];
    for (const [i, ts] of stamps.entries()) await log.appendAsLeader(makeBatch(2, `p${i}`, ts), 0);
    expect(await log.deleteRetainedSegments()).toBe(1);
    expect(log.segmentInfo.map((s) => s.baseOffset)).toEqual([4, 8, 12]);
  });

  it('deletes the oldest closed segments while the partition is over retention.bytes', async () => {
    log = await PartitionLog.open(dir.path, {
      config: { segmentBytes: batchSize * 2, retentionMs: -1, retentionBytes: batchSize * 5 },
    });
    for (let i = 0; i < 9; i++) await log.appendAsLeader(makeBatch(2, `s${i}`), 0);
    expect(log.sizeBytes).toBe(batchSize * 9);
    expect(await log.deleteRetainedSegments()).toBe(2);
    expect(log.sizeBytes).toBe(batchSize * 5);
    expect(log.segmentInfo.map((s) => s.baseOffset)).toEqual([8, 12, 16]);
  });

  it('keeps everything with retention.ms and retention.bytes both off', async () => {
    log = await PartitionLog.open(dir.path, {
      config: { segmentBytes: batchSize * 2, retentionMs: -1, retentionBytes: -1 },
    });
    for (let i = 0; i < 6; i++) await log.appendAsLeader(makeBatch(2, 'kk', 0), 0);
    expect(await log.deleteRetainedSegments()).toBe(0);
  });

  it('moves the leader-epoch checkpoint start forward with the log start', async () => {
    const clock = new FakeClock(10 * DAY);
    log = await PartitionLog.open(dir.path, {
      config: { segmentBytes: batchSize * 2, retentionMs: DAY },
      clock: clock.now,
    });
    for (let i = 0; i < 6; i++) await log.appendAsLeader(makeBatch(2, `e${i}`, DAY), i < 3 ? 1 : 2);
    await log.deleteRetainedSegments();
    expect(log.logStartOffset).toBe(8);
    expect(log.epochs.entries()).toEqual([{ epoch: 2, startOffset: 8 }]);
  });
});
