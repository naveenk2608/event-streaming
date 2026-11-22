import { access, readdir, stat, truncate } from 'node:fs/promises';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { CLEAN_SHUTDOWN_FILE, LogManager, parsePartitionDirName, partitionDirName } from '@tributary/storage';
import { makeBatch, tempDir } from './helpers.js';

describe('LogManager', () => {
  let dir: { path: string; cleanup: () => Promise<void> };
  beforeEach(async () => {
    dir = await tempDir('trib-logs-');
  });
  afterEach(async () => {
    await dir.cleanup();
  });

  it('names partition directories topic-partition, even for topics with dashes', () => {
    expect(partitionDirName('orders', 2)).toBe('orders-2');
    expect(parsePartitionDirName('order-events-11')).toEqual({ topic: 'order-events', partition: 11 });
    expect(parsePartitionDirName('notapartition')).toBeUndefined();
    expect(() => partitionDirName('bad/name', 0)).toThrow(RangeError);
  });

  it('writes the clean-shutdown marker on close and removes it on open', async () => {
    let logs = await LogManager.open(dir.path);
    expect(logs.cleanShutdown).toBe(false);
    const orders = await logs.getOrCreate('orders', 2);
    await orders.appendAsLeader(makeBatch(3), 0);
    await logs.close();
    await access(join(dir.path, CLEAN_SHUTDOWN_FILE));

    logs = await LogManager.open(dir.path);
    expect(logs.cleanShutdown).toBe(true);
    await expect(access(join(dir.path, CLEAN_SHUTDOWN_FILE))).rejects.toThrow();
    expect(logs.get('orders', 2)?.logEndOffset).toBe(3);
    expect([...logs.entries()].map(([t, p]) => [t, p])).toEqual([['orders', 2]]);
    await logs.close();
  });

  it('runs recovery on every partition after a crash (no marker)', async () => {
    let logs = await LogManager.open(dir.path);
    const a = await logs.getOrCreate('a', 0);
    const b = await logs.getOrCreate('b', 0);
    await a.appendAsLeader(makeBatch(2), 0);
    await a.appendAsLeader(makeBatch(2), 0);
    await b.appendAsLeader(makeBatch(2), 0);
    // Simulate a crash: close the files without the marker, then tear the tail of a-0.
    await a.close();
    await b.close();
    const aFile = join(dir.path, 'a-0', '00000000000000000000.log');
    await truncate(aFile, (await stat(aFile)).size - 5);

    logs = await LogManager.open(dir.path);
    expect(logs.cleanShutdown).toBe(false);
    expect(logs.get('a', 0)?.logEndOffset).toBe(2);
    expect(logs.get('b', 0)?.logEndOffset).toBe(2);
    await logs.close();
  });

  it('deletes a partition and its directory', async () => {
    const logs = await LogManager.open(dir.path);
    await logs.getOrCreate('gone', 0);
    await logs.delete('gone', 0);
    expect(logs.get('gone', 0)).toBeUndefined();
    expect(await readdir(dir.path)).not.toContain('gone-0');
    await logs.close();
  });
});
