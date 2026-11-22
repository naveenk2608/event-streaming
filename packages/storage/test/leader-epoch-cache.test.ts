import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { LeaderEpochCache } from '../src/leader-epoch-cache.js';

describe('LeaderEpochCache', () => {
  let dir: string;
  let path: string;
  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'trib-epochs-'));
    path = join(dir, 'leader-epoch-checkpoint');
  });
  afterEach(async () => {
    await rm(dir, { recursive: true, force: true });
  });

  it('records new epochs, ignores repeats and -1, and persists them', async () => {
    const cache = await LeaderEpochCache.open(path);
    await cache.assign(-1, 0);
    await cache.assign(0, 0);
    await cache.assign(0, 10);
    await cache.assign(2, 25);
    await expect(cache.assign(1, 30)).rejects.toThrow(RangeError);
    expect(cache.entries()).toEqual([
      { epoch: 0, startOffset: 0 },
      { epoch: 2, startOffset: 25 },
    ]);
    expect(await readFile(path, 'utf8')).toBe('0\n2\n0 0\n2 25\n');
    const again = await LeaderEpochCache.open(path);
    expect(again.entries()).toEqual(cache.entries());
  });

  it('answers where an epoch ends, using the largest epoch at or below the request', async () => {
    const cache = await LeaderEpochCache.open(path);
    await cache.assign(1, 0);
    await cache.assign(3, 40);
    await cache.assign(4, 90);
    expect(cache.endOffsetFor(0, 120)).toEqual({ epoch: -1, endOffset: -1 });
    expect(cache.endOffsetFor(1, 120)).toEqual({ epoch: 1, endOffset: 40 });
    expect(cache.endOffsetFor(2, 120)).toEqual({ epoch: 1, endOffset: 40 });
    expect(cache.endOffsetFor(3, 120)).toEqual({ epoch: 3, endOffset: 90 });
    expect(cache.endOffsetFor(9, 120)).toEqual({ epoch: 4, endOffset: 120 });
  });

  it('truncates from the end after log truncation and from the start after retention', async () => {
    const cache = await LeaderEpochCache.open(path);
    await cache.assign(1, 0);
    await cache.assign(2, 50);
    await cache.assign(3, 80);
    await cache.truncateFromEnd(60);
    expect(cache.entries()).toEqual([
      { epoch: 1, startOffset: 0 },
      { epoch: 2, startOffset: 50 },
    ]);
    await cache.truncateFromStart(55);
    expect(cache.entries()).toEqual([{ epoch: 2, startOffset: 55 }]);
    expect((await LeaderEpochCache.open(path)).entries()).toEqual([{ epoch: 2, startOffset: 55 }]);
  });

  it('refuses a malformed file', async () => {
    await writeFile(path, '0\n3\n1 0\n');
    await expect(LeaderEpochCache.open(path)).rejects.toThrow(/Malformed/);
  });
});
