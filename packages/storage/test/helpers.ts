import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { encodeRecordBatchSync, type ProducedRecord } from '@tributary/protocol';

/** A batch of `count` small records; `tag` makes contents distinct, `timestamp` is fixed for determinism. */
export function makeBatch(count: number, tag = 'r', timestamp = 1_700_000_000_000, valueBytes = 16): Buffer {
  const records: ProducedRecord[] = [];
  for (let i = 0; i < count; i++) {
    records.push({
      key: Buffer.from(`${tag}-key-${i % 7}`),
      value: Buffer.from(`${tag}-${i}-`.padEnd(valueBytes, 'x')),
      timestamp: timestamp + i,
    });
  }
  return encodeRecordBatchSync(records);
}

export async function tempDir(
  prefix = 'trib-storage-',
): Promise<{ path: string; cleanup: () => Promise<void> }> {
  const path = await mkdtemp(join(tmpdir(), prefix));
  return { path, cleanup: () => rm(path, { recursive: true, force: true }) };
}

/** A fake wall clock tests can move forward. */
export class FakeClock {
  constructor(public nowMs = 1_700_000_000_000) {}
  readonly now = (): number => this.nowMs;
  advance(ms: number): void {
    this.nowMs += ms;
  }
}
