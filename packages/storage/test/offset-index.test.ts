import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { OffsetIndex } from '../src/offset-index.js';

describe('OffsetIndex', () => {
  let dir: string;
  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'trib-index-'));
  });
  afterEach(async () => {
    await rm(dir, { recursive: true, force: true });
  });

  it('stores 8-byte entries of relative offset and position, and finds the floor entry', async () => {
    const path = join(dir, '00000000000000001000.index');
    const { index, valid } = await OffsetIndex.open(path, 1000);
    expect(valid).toBe(false); // new file
    await index.append(1000, 0);
    await index.append(1010, 4200);
    await index.append(1025, 9000);
    expect(index.lookup(999)).toEqual({ offset: 1000, position: 0 });
    expect(index.lookup(1009)).toEqual({ offset: 1000, position: 0 });
    expect(index.lookup(1010)).toEqual({ offset: 1010, position: 4200 });
    expect(index.lookup(5000)).toEqual({ offset: 1025, position: 9000 });
    await index.close();
    const bytes = await readFile(path);
    expect(bytes.length).toBe(24);
    expect([bytes.readInt32BE(8), bytes.readInt32BE(12)]).toEqual([10, 4200]);
  });

  it('reloads a valid file and rejects non-increasing entries', async () => {
    const path = join(dir, 'a.index');
    const first = await OffsetIndex.open(path, 0);
    await first.index.append(5, 100);
    await expect(first.index.append(5, 200)).rejects.toThrow(RangeError);
    await expect(first.index.append(6, 100)).rejects.toThrow(RangeError);
    await first.index.close();
    const again = await OffsetIndex.open(path, 0);
    expect(again.valid).toBe(true);
    expect(again.index.entries).toBe(1);
    expect(again.index.lookup(7)).toEqual({ offset: 5, position: 100 });
    await again.index.close();
  });

  it('reports a partial or disordered file as invalid and starts empty', async () => {
    const path = join(dir, 'b.index');
    await writeFile(path, Buffer.from([0, 0, 0, 1, 0, 0, 0, 2, 0, 0]));
    const { index, valid } = await OffsetIndex.open(path, 0);
    expect(valid).toBe(false);
    expect(index.entries).toBe(0);
    await index.close();
    expect((await readFile(path)).length).toBe(0);
  });

  it('truncates entries at or past a file position', async () => {
    const { index } = await OffsetIndex.open(join(dir, 'c.index'), 0);
    for (const [o, p] of [
      [1, 10],
      [2, 20],
      [3, 30],
    ] as const) {
      await index.append(o, p);
    }
    await index.truncateToPosition(20);
    expect(index.entries).toBe(1);
    expect(index.last).toEqual({ offset: 1, position: 10 });
    await index.append(4, 40);
    expect(index.entries).toBe(2);
    await index.close();
  });

  it('grows past its initial buffer', async () => {
    const { index } = await OffsetIndex.open(join(dir, 'd.index'), 0);
    for (let i = 1; i <= 500; i++) await index.append(i, i * 100);
    expect(index.lookup(250)).toEqual({ offset: 250, position: 25_000 });
    await index.close();
  });
});
