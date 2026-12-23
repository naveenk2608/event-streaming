import {
  CorruptRecordBatchError,
  decodeRecordBatchSync,
  encodeRecordBatchSync,
  isCompacted,
  nextOffsetAfter,
  scanBatches,
  stampBatch,
  type StoredRecord,
} from '@tributary/protocol';
import { NonContiguousAppendError, PartitionLog } from '@tributary/storage';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { selectCompactionRecords } from '../src/log-compaction.js';
import { FakeClock, tempDir } from './helpers.js';

const DAY = 24 * 60 * 60 * 1000;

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

describe('PartitionLog.compact', () => {
  let dir: { path: string; cleanup: () => Promise<void> };
  let log: PartitionLog | undefined;
  const clock = new FakeClock(10 * DAY);

  beforeEach(async () => {
    dir = await tempDir('trib-compaction-');
    clock.nowMs = 10 * DAY;
  });
  afterEach(async () => {
    await log?.close();
    log = undefined;
    await dir.cleanup();
  });

  /** One batch per call, so every segment (two batches) can be reasoned about. */
  const batch = (
    records: Array<[string | null, string | null, number?]>,
    producer?: { id: number; seq: number },
  ) =>
    encodeRecordBatchSync(
      records.map(([key, value, ts]) => ({
        key: key === null ? null : Buffer.from(key),
        value: value === null ? null : Buffer.from(value),
        timestamp: ts ?? clock.nowMs,
      })),
      producer ? { producerId: producer.id, producerEpoch: 0, baseSequence: producer.seq } : {},
    );

  async function readAll(l: PartitionLog): Promise<StoredRecord[]> {
    const out: StoredRecord[] = [];
    let offset = l.logStartOffset;
    while (offset < l.logEndOffset) {
      const { records } = await l.read(offset, { maxBytes: 1 << 20 });
      if (records.length === 0) break;
      for (const { position, size, header } of scanBatches(records)) {
        out.push(...decodeRecordBatchSync(records.subarray(position, position + size)).records);
        offset = nextOffsetAfter(header);
      }
    }
    return out;
  }

  const view = (records: StoredRecord[]) =>
    records.map((r) => `${r.offset}:${r.key?.toString() ?? '∅'}=${r.value?.toString() ?? 'tombstone'}`);

  async function openCompacted(): Promise<PartitionLog> {
    // Two one-record batches with short keys and values fill a segment.
    const size = batch([['key', 'value-xyz']]).length;
    return PartitionLog.open(dir.path, {
      config: { segmentBytes: size * 2 + 1, cleanupPolicy: 'compact', deleteRetentionMs: DAY },
      clock: clock.now,
    });
  }

  it('keeps only the newest value per key in closed segments, with every offset unchanged', async () => {
    log = await openCompacted();
    for (const [k, v] of [
      ['a', 'a1'],
      ['b', 'b1'],
      ['a', 'a2'],
      ['c', 'c1'],
      ['b', 'b2'],
      ['a', 'a3'],
      ['d', 'd1'],
    ]) {
      await log.appendAsLeader(batch([[k!, v!]]), 0);
    }
    expect(log.segmentInfo.map((s) => s.baseOffset)).toEqual([0, 2, 4, 6]);
    const before = log.logEndOffset;

    const result = await log.compact(log.logEndOffset);
    // a1, b1 and a2 have newer copies in closed segments; a3 (offset 5) is the newest a.
    expect(result.recordsRemoved).toBe(3);
    expect(view(await readAll(log))).toEqual(['3:c=c1', '4:b=b2', '5:a=a3', '6:d=d1']);
    expect(log.logEndOffset).toBe(before);
    expect(log.logStartOffset).toBe(0);
    expect(log.segmentInfo.map((s) => [s.baseOffset, s.nextOffset])).toEqual([
      [0, 2],
      [2, 4],
      [4, 6],
      [6, 7],
    ]);
    // Offsets 0 and 1 lost every record: one empty batch keeps their range, so a read from 1 returns it
    // and the reader moves on to offset 2, exactly as after any other batch.
    const { records } = await log.read(1, { maxBytes: 1 << 20 });
    const [first] = scanBatches(records);
    expect(first?.header).toMatchObject({ baseOffset: 0, lastOffsetDelta: 1, recordCount: 0 });
  });

  it('never rewrites the active segment, nor anything past the cleanable offset', async () => {
    log = await openCompacted();
    for (const v of ['1', '2', '3', '4', '5']) await log.appendAsLeader(batch([['k', v]]), 0);
    // Segments [0,2) [2,4) closed, [4,5) active. With only offset 2 committed, just [0,2) is cleanable.
    await log.compact(2);
    expect(view(await readAll(log))).toEqual(['1:k=2', '2:k=3', '3:k=4', '4:k=5']);
    await log.compact(log.logEndOffset);
    expect(view(await readAll(log))).toEqual(['3:k=4', '4:k=5']);
  });

  it('removes tombstones only once delete.retention.ms has passed, and keeps null-key records', async () => {
    log = await openCompacted();
    await log.appendAsLeader(batch([['gone', 'value']]), 0);
    await log.appendAsLeader(batch([['gone', null]]), 0); // tombstone at offset 1
    await log.appendAsLeader(batch([[null, 'no key 1']]), 0);
    await log.appendAsLeader(batch([[null, 'no key 2']]), 0);
    await log.appendAsLeader(batch([['active', 'x']]), 0);

    await log.compact(log.logEndOffset);
    expect(view(await readAll(log))).toEqual([
      '1:gone=tombstone',
      '2:∅=no key 1',
      '3:∅=no key 2',
      '4:active=x',
    ]);

    clock.advance(DAY);
    await log.compact(log.logEndOffset);
    expect(view(await readAll(log))).toEqual(['2:∅=no key 1', '3:∅=no key 2', '4:active=x']);
  });

  it('survives a reopen, with the index rebuilt and the tail where it was', async () => {
    log = await openCompacted();
    for (const v of ['1', '2', '3', '4', '5', '6'])
      await log.appendAsLeader(
        batch([
          ['k', v],
          ['j', v],
        ]),
        0,
      );
    await log.compact(log.logEndOffset);
    const compacted = view(await readAll(log));
    const end = log.logEndOffset;
    await log.close();
    log = await openCompacted();
    expect(view(await readAll(log))).toEqual(compacted);
    expect(log.logEndOffset).toBe(end);
    await log.appendAsLeader(batch([['k', 'after']]), 0);
    expect(log.logEndOffset).toBe(end + 1);
  });

  it("keeps a producer's newest batch, emptied, so a resend is still recognised as a duplicate", async () => {
    log = await openCompacted();
    await log.appendAsLeader(batch([['k', 'from producer']], { id: 9, seq: 0 }), 0);
    await log.appendAsLeader(batch([['k', 'newer, no producer']]), 0);
    await log.appendAsLeader(batch([['x', 'x']]), 0);
    await log.appendAsLeader(batch([['y', 'y']]), 0);
    await log.compact(log.logEndOffset);
    expect(view(await readAll(log))).toEqual(['1:k=newer, no producer', '2:x=x', '3:y=y']);
    await log.close();
    log = await openCompacted(); // producer state rebuilt from the compacted headers
    const resend = await log.appendAsLeader(batch([['k', 'from producer']], { id: 9, seq: 0 }), 0);
    expect(resend).toMatchObject({ duplicate: true, baseOffset: 0 });
  });

  it('rejects compacted batches from producers, and lets followers copy the compacted log exactly', async () => {
    log = await openCompacted();
    // One batch per segment, each with a key that a later batch replaces and one of its own.
    log.updateConfig({
      segmentBytes:
        batch([
          ['k', '1'],
          ['u1', '1'],
        ]).length + 1,
    });
    for (const v of ['1', '2', '3', '4', '5'])
      await log.appendAsLeader(
        batch([
          ['k', v],
          [`u${v}`, v],
        ]),
        0,
      );
    await log.compact(log.logEndOffset);
    const { records } = await log.read(0, { maxBytes: 1 << 20 });
    const first = scanBatches(records).next().value!;
    const compactedBatch = Buffer.from(records.subarray(first.position, first.position + first.size));
    expect(isCompacted(first.header)).toBe(true);
    // Checked before queueing, like a bad CRC, so it throws at once.
    expect(() => log!.appendAsLeader(Buffer.from(compactedBatch), 0)).toThrow(CorruptRecordBatchError);

    const followerDir = await tempDir('trib-compaction-follower-');
    const follower = await PartitionLog.open(followerDir.path, { clock: clock.now });
    try {
      let offset = 0;
      while (offset < log.logEndOffset) {
        const { records: chunk } = await log.read(offset, { maxBytes: 1 << 20 });
        for (const b of scanBatches(chunk)) {
          await follower.appendAsFollower(Buffer.from(chunk.subarray(b.position, b.position + b.size)));
          offset = nextOffsetAfter(b.header);
        }
      }
      expect(follower.logEndOffset).toBe(log.logEndOffset);
      expect(view(await readAll(follower))).toEqual(view(await readAll(log)));
      // A batch that skips offsets is still refused.
      const skipping = batch([['z', 'z']]);
      stampBatch(skipping, follower.logEndOffset + 5, 0);
      await expect(follower.appendAsFollower(skipping)).rejects.toBeInstanceOf(NonContiguousAppendError);
    } finally {
      await follower.close();
      await followerDir.cleanup();
    }
  });

  it('does not delete old segments of a compact-only topic by age', async () => {
    log = await openCompacted();
    for (const v of ['1', '2', '3']) await log.appendAsLeader(batch([['k' + v, v, 1]]), 0);
    log.updateConfig({ retentionMs: 1 });
    expect(await log.deleteRetainedSegments()).toBe(0);
    log.updateConfig({ cleanupPolicy: 'compact,delete' });
    expect(await log.deleteRetainedSegments()).toBe(1);
  });
});
