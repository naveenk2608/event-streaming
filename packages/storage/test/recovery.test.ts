import { readFile, rm, stat, truncate, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import fc from 'fast-check';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { scanBatches } from '@tributary/protocol';
import { PartitionLog } from '@tributary/storage';
import { makeBatch, tempDir } from './helpers.js';

const activeLogFile = (log: PartitionLog): string => {
  const base = log.segmentInfo[log.segmentInfo.length - 1]?.baseOffset ?? 0;
  return join(log.dir, `${String(base).padStart(20, '0')}.log`);
};

async function readAll(log: PartitionLog): Promise<Buffer> {
  const parts: Buffer[] = [];
  let offset = log.logStartOffset;
  while (offset < log.logEndOffset) {
    const { records } = await log.read(offset, { maxBytes: 1 << 20 });
    const batches = [...scanBatches(records)];
    const last = batches[batches.length - 1];
    if (!last) break;
    parts.push(records);
    offset = last.header.baseOffset + last.header.lastOffsetDelta + 1;
  }
  return Buffer.concat(parts);
}

describe('crash recovery', () => {
  let dir: { path: string; cleanup: () => Promise<void> };
  beforeEach(async () => {
    dir = await tempDir('trib-recovery-');
  });
  afterEach(async () => {
    await dir.cleanup();
  });

  it('truncates to the last valid batch whatever number of bytes is chopped off the tail', async () => {
    let run = 0;
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 1, max: 400 }), async (chop) => {
        const path = join(dir.path, `p${run++}`);
        let log = await PartitionLog.open(path);
        const sizes: number[] = [];
        const ends: number[] = [];
        for (let i = 0; i < 8; i++) {
          const res = await log.appendAsLeader(makeBatch(3, `c${i}`), 0);
          sizes.push(log.sizeBytes);
          ends.push(res.logEndOffset);
        }
        const intact = await readAll(log);
        const file = activeLogFile(log);
        await log.close();

        const fullSize = (await stat(file)).size;
        const cutTo = Math.max(0, fullSize - chop);
        await truncate(file, cutTo);

        log = await PartitionLog.open(path, { recover: true });
        // The last batch that still fits entirely within the chopped file.
        let expectedSize = 0;
        let expectedLeo = 0;
        sizes.forEach((s, i) => {
          if (s <= cutTo) {
            expectedSize = s;
            expectedLeo = ends[i] as number;
          }
        });
        expect(log.logEndOffset).toBe(expectedLeo);
        expect(log.sizeBytes).toBe(expectedSize);
        expect((await stat(file)).size).toBe(expectedSize);
        expect((await readAll(log)).equals(intact.subarray(0, expectedSize))).toBe(true);

        // The log keeps working: the next append continues from the recovered LEO.
        const next = await log.appendAsLeader(makeBatch(1, 'after'), 1);
        expect(next.baseOffset).toBe(expectedLeo);
        await log.close();
      }),
      { numRuns: 25, seed: 20261123 },
    );
  });

  it('truncates at a batch whose CRC no longer matches', async () => {
    let log = await PartitionLog.open(dir.path);
    for (let i = 0; i < 5; i++) await log.appendAsLeader(makeBatch(2, `x${i}`), 0);
    const sizeAfterTwo = makeBatch(2, 'x0').length * 2;
    const file = activeLogFile(log);
    await log.close();
    const bytes = await readFile(file);
    bytes[sizeAfterTwo + 70] = (bytes[sizeAfterTwo + 70] as number) ^ 0xff; // inside batch 3's records
    await writeFile(file, bytes);

    log = await PartitionLog.open(dir.path, { recover: true });
    expect(log.logEndOffset).toBe(4);
    expect(log.sizeBytes).toBe(sizeAfterTwo);
    await log.close();
  });

  it('rebuilds a missing index from the scan', async () => {
    const batchSize = makeBatch(2).length;
    const config = { indexIntervalBytes: batchSize };
    let log = await PartitionLog.open(dir.path, { config });
    for (let i = 0; i < 10; i++) await log.appendAsLeader(makeBatch(2), 0);
    await log.close();
    await rm(join(dir.path, '00000000000000000000.index'));

    log = await PartitionLog.open(dir.path, { config, recover: true });
    expect((await stat(join(dir.path, '00000000000000000000.index'))).size).toBeGreaterThan(0);
    const { records } = await log.read(13, { maxBytes: 1 });
    expect([...scanBatches(records)][0]?.header.baseOffset).toBe(12);
    await log.close();
  });

  it('skips closed segments, which were fsynced when they rolled', async () => {
    const batchSize = makeBatch(2).length;
    let log = await PartitionLog.open(dir.path, { config: { segmentBytes: batchSize * 2 } });
    for (let i = 0; i < 6; i++) await log.appendAsLeader(makeBatch(2), 0);
    expect(log.segmentInfo.map((s) => s.baseOffset)).toEqual([0, 4, 8]);
    await log.close();
    // Damage a closed segment: recovery must not scan (or truncate) it.
    const closedFile = join(dir.path, '00000000000000000004.log');
    const bytes = await readFile(closedFile);
    bytes[bytes.length - 1] = (bytes[bytes.length - 1] as number) ^ 0xff;
    await writeFile(closedFile, bytes);

    log = await PartitionLog.open(dir.path, { config: { segmentBytes: batchSize * 2 }, recover: true });
    expect(log.logEndOffset).toBe(12);
    expect((await stat(closedFile)).size).toBe(batchSize * 2);
    await log.close();
  });

  it('drops a torn partial batch even on a clean open, so readers never see it', async () => {
    let log = await PartitionLog.open(dir.path);
    await log.appendAsLeader(makeBatch(2), 0);
    const file = activeLogFile(log);
    await log.close();
    const whole = await readFile(file);
    await writeFile(file, Buffer.concat([whole, whole.subarray(0, 30)]));
    log = await PartitionLog.open(dir.path);
    expect(log.logEndOffset).toBe(2);
    expect((await stat(file)).size).toBe(whole.length);
    await log.close();
  });
});
