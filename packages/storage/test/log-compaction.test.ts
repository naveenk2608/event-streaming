import type { StoredRecord } from '@tributary/protocol';
import { describe, expect, it } from 'vitest';
import { selectCompactionRecords } from '../src/log-compaction.js';

const record = (
  offset: number,
  key: string | null,
  value: string | null,
  timestamp = offset,
): StoredRecord => ({
  offset,
  timestamp,
  key: key === null ? null : Buffer.from(key),
  value: value === null ? null : Buffer.from(value),
  headers: [],
});

describe('log compaction', () => {
  it('keeps only the latest record for each key', () => {
    const result = selectCompactionRecords(
      [record(0, 'a', 'old'), record(1, 'b', 'bee'), record(2, 'a', 'new')],
      { deleteRetentionMs: 60_000, nowMs: 100 },
    );

    expect(result.map((entry) => [entry.offset, entry.key?.toString(), entry.value?.toString()])).toEqual([
      [1, 'b', 'bee'],
      [2, 'a', 'new'],
    ]);
  });

  it('expires old tombstones but retains recent tombstones', () => {
    const result = selectCompactionRecords(
      [record(0, 'old', null, 100), record(1, 'recent', null, 1_900), record(2, 'kept', 'value', 100)],
      { deleteRetentionMs: 1_000, nowMs: 2_000 },
    );

    expect(result.map((entry) => entry.key?.toString())).toEqual(['recent', 'kept']);
  });

  it('leaves null-key records unchanged', () => {
    const result = selectCompactionRecords([record(3, null, 'one'), record(4, null, 'two')], {
      deleteRetentionMs: 1_000,
      nowMs: 10_000,
    });

    expect(result.map((entry) => entry.offset)).toEqual([3, 4]);
  });

  it('rejects negative delete retention', () => {
    expect(() => selectCompactionRecords([], { deleteRetentionMs: -1, nowMs: 0 })).toThrow(RangeError);
  });
});
