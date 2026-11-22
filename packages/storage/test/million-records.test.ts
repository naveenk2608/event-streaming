import { createHash } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { encodeRecordBatchSync, scanBatches, type ProducedRecord } from '@tributary/protocol';
import { LogManager } from '@tributary/storage';
import { tempDir } from './helpers.js';

/**
 * Phase 1 "Done when": append 1,000,000 records across many segments, reopen the log, and read back
 * identical bytes.
 */
describe('one million records', () => {
  const TOTAL = 1_000_000;
  const PER_BATCH = 500;
  let dir: { path: string; cleanup: () => Promise<void> };

  beforeAll(async () => {
    dir = await tempDir('trib-million-');
  });
  afterAll(async () => {
    await dir.cleanup();
  });

  it('reads back identical bytes after reopening', { timeout: 300_000 }, async () => {
    const config = { segmentBytes: 1024 * 1024, flushMs: 60_000 };
    let logs = await LogManager.open(dir.path, { config });
    let log = await logs.getOrCreate('million', 0);
    const written = createHash('sha256');
    let writtenBytes = 0;

    for (let base = 0; base < TOTAL; base += PER_BATCH) {
      const records: ProducedRecord[] = [];
      for (let i = 0; i < PER_BATCH; i++) {
        const n = base + i;
        records.push({
          key: Buffer.from(`user-${n % 1000}`),
          value: Buffer.from(`{"n":${n},"total":${(n * 7919) % 100_000}}`),
          timestamp: 1_700_000_000_000 + n,
        });
      }
      const batch = encodeRecordBatchSync(records);
      await log.appendAsLeader(batch, 3); // stamped in place, so `batch` now holds the stored bytes
      written.update(batch);
      writtenBytes += batch.length;
    }
    expect(log.logEndOffset).toBe(TOTAL);
    const segments = log.segmentInfo.length;
    expect(segments).toBeGreaterThan(20);
    await logs.close();

    logs = await LogManager.open(dir.path, { config });
    expect(logs.cleanShutdown).toBe(true);
    log = logs.get('million', 0)!;
    expect(log.logEndOffset).toBe(TOTAL);
    expect(log.segmentInfo).toHaveLength(segments);

    const read = createHash('sha256');
    let readBytes = 0;
    let offset = 0;
    let records = 0;
    while (offset < log.logEndOffset) {
      const result = await log.read(offset, { maxBytes: 256 * 1024 });
      const batches = [...scanBatches(result.records)];
      expect(batches.length).toBeGreaterThan(0);
      for (const b of batches) records += b.header.recordCount;
      read.update(result.records);
      readBytes += result.records.length;
      const last = batches[batches.length - 1]!;
      offset = last.header.baseOffset + last.header.lastOffsetDelta + 1;
    }
    expect(records).toBe(TOTAL);
    expect(readBytes).toBe(writtenBytes);
    expect(read.digest('hex')).toBe(written.digest('hex'));
    await logs.close();
  });
});
