import type { StoredRecord } from '@tributary/protocol';

export interface LogCompactionOptions {
  /** Retain tombstones for this many milliseconds before removing them. */
  deleteRetentionMs: number;
  /** Current time used to expire old tombstones. */
  nowMs: number;
}

/**
 * Selects the records that survive log compaction.
 * Keys are retained as their latest record; null-key records are retained unchanged.
 * Tombstones are removed only after deleteRetentionMs has elapsed.
 */
export function selectCompactionRecords(
  records: readonly StoredRecord[],
  options: LogCompactionOptions,
): StoredRecord[] {
  if (options.deleteRetentionMs < 0) {
    throw new RangeError('deleteRetentionMs must be non-negative');
  }

  const latestByKey = new Map<string, StoredRecord>();
  const keyless: StoredRecord[] = [];

  for (const record of records) {
    if (record.key === null) {
      keyless.push(record);
      continue;
    }
    const key = record.key.toString('hex');
    const previous = latestByKey.get(key);
    if (
      previous === undefined ||
      record.offset > previous.offset ||
      (record.offset === previous.offset && record.timestamp >= previous.timestamp)
    ) {
      latestByKey.set(key, record);
    }
  }

  const survivors = [...latestByKey.values(), ...keyless];
  return survivors
    .filter((record) => {
      if (record.key === null || record.value !== null) return true;
      return options.nowMs - record.timestamp < options.deleteRetentionMs;
    })
    .sort((a, b) => a.offset - b.offset);
}
