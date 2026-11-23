import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import {
  encodeRecordBatchSync,
  readBatchHeader,
  scanBatches,
  stampBatch,
  type RecordBatchHeader,
} from '@tributary/protocol';
import { OutOfOrderSequenceError, PartitionLog, ProducerStateManager, Segment } from '@tributary/storage';
import { tempDir } from './helpers.js';

/** A batch of `count` records from an idempotent producer, numbered from `baseSequence`. */
function producerBatch(producerId: number, baseSequence: number, count = 2, producerEpoch = 0): Buffer {
  const records = Array.from({ length: count }, (_, i) => ({
    key: null,
    value: Buffer.from(`p${producerId}-e${producerEpoch}-s${baseSequence + i}`),
    timestamp: 1_700_000_000_000,
  }));
  return encodeRecordBatchSync(records, { producerId, producerEpoch, baseSequence });
}

/** The header of a batch as if appended at `baseOffset`. */
const at = (batch: Buffer, baseOffset: number): RecordBatchHeader => ({
  ...readBatchHeader(batch),
  baseOffset,
});

describe('ProducerStateManager', () => {
  it('accepts a new producer at sequence 0 and each batch that continues it', () => {
    const state = new ProducerStateManager();
    expect(state.check(at(producerBatch(7, 0, 3), 0))).toBeUndefined();
    state.update(at(producerBatch(7, 0, 3), 0));
    expect(state.check(at(producerBatch(7, 3, 2), 3))).toBeUndefined();
    state.update(at(producerBatch(7, 3, 2), 3));
    expect(state.entry(7)).toEqual({
      producerEpoch: 0,
      batches: [
        { firstSequence: 0, lastSequence: 2, baseOffset: 0, lastOffset: 2 },
        { firstSequence: 3, lastSequence: 4, baseOffset: 3, lastOffset: 4 },
      ],
    });
  });

  it('recognises a resend of any of the last five batches and returns where it landed', () => {
    const state = new ProducerStateManager();
    for (let i = 0; i < 6; i++) state.update(at(producerBatch(1, i * 2), 100 + i * 2));
    // Batches 1..5 (sequences 2..11) are remembered; batch 0 (sequences 0..1) has been forgotten.
    for (let i = 1; i < 6; i++) {
      expect(state.check(at(producerBatch(1, i * 2), 999))).toMatchObject({ baseOffset: 100 + i * 2 });
    }
    expect(() => state.check(at(producerBatch(1, 0), 999))).toThrow(OutOfOrderSequenceError);
    expect(state.entry(1)?.batches).toHaveLength(ProducerStateManager.MAX_BATCHES);
  });

  it('rejects a gap, a batch overlapping the last one, and an older epoch', () => {
    const state = new ProducerStateManager();
    state.update(at(producerBatch(1, 0, 2, 1), 0)); // epoch 1, sequences 0..1
    expect(() => state.check(at(producerBatch(1, 5, 2, 1), 2))).toThrow(/expected 2/);
    expect(() => state.check(at(producerBatch(1, 1, 3, 1), 2))).toThrow(/expected 2/);
    expect(() => state.check(at(producerBatch(1, 2, 2, 0), 2))).toThrow(/older than the current epoch/);
    expect(() => state.check(at(producerBatch(1, 2, 2, 0), 2))).toThrow(OutOfOrderSequenceError);
  });

  it('requires sequence 0 from an unknown producer or a new epoch, which then starts afresh', () => {
    const state = new ProducerStateManager();
    expect(() => state.check(at(producerBatch(9, 4), 0))).toThrow(/unknown producer or epoch/);
    state.update(at(producerBatch(9, 0, 4), 0));
    expect(() => state.check(at(producerBatch(9, 4, 1, 1), 4))).toThrow(OutOfOrderSequenceError);
    expect(state.check(at(producerBatch(9, 0, 1, 1), 4))).toBeUndefined();
    state.update(at(producerBatch(9, 0, 1, 1), 4));
    expect(state.entry(9)).toEqual({
      producerEpoch: 1,
      batches: [{ firstSequence: 0, lastSequence: 0, baseOffset: 4, lastOffset: 4 }],
    });
  });

  it('wraps sequences from 2^31 - 1 back to 0', () => {
    const state = new ProducerStateManager();
    state.update({ ...at(producerBatch(3, 0), 0), baseSequence: 2 ** 31 - 2 }); // sequences 2^31-2, 2^31-1
    expect(state.check(at(producerBatch(3, 0), 2))).toBeUndefined();
  });

  it('ignores batches from producers that are not idempotent', () => {
    const state = new ProducerStateManager();
    const plain = at(encodeRecordBatchSync([{ key: null, value: Buffer.from('x') }]), 0);
    expect(state.check(plain)).toBeUndefined();
    state.update(plain);
    expect(state.producerCount).toBe(0);
  });
});

describe('PartitionLog with idempotent producers', () => {
  let dir: { path: string; cleanup: () => Promise<void> };
  let log: PartitionLog | undefined;
  beforeEach(async () => {
    dir = await tempDir();
  });
  afterEach(async () => {
    await log?.close();
    log = undefined;
    await dir.cleanup();
  });

  it('answers a resent batch with its original offsets and writes nothing', async () => {
    log = await PartitionLog.open(dir.path);
    const first = await log.appendAsLeader(producerBatch(1, 0, 3), 0);
    await log.appendAsLeader(producerBatch(2, 0, 1), 0); // another producer in between
    const again = await log.appendAsLeader(producerBatch(1, 0, 3), 0);
    expect(again).toMatchObject({
      baseOffset: first.baseOffset,
      lastOffset: first.lastOffset,
      duplicate: true,
    });
    expect(log.logEndOffset).toBe(4);
    expect(first.duplicate).toBeUndefined();
  });

  it('rejects a sequence gap without writing it', async () => {
    log = await PartitionLog.open(dir.path);
    await log.appendAsLeader(producerBatch(1, 0, 2), 0);
    await expect(log.appendAsLeader(producerBatch(1, 5, 2), 0)).rejects.toBeInstanceOf(
      OutOfOrderSequenceError,
    );
    expect(log.logEndOffset).toBe(2);
    // The log still works for the right sequence.
    expect((await log.appendAsLeader(producerBatch(1, 2, 2), 0)).baseOffset).toBe(2);
  });

  it('rebuilds the state from batch headers when reopened, across segments', async () => {
    log = await PartitionLog.open(dir.path, { config: { segmentBytes: 300 } });
    for (let s = 0; s < 20; s += 2) await log.appendAsLeader(producerBatch(1, s, 2), 0);
    const last = await log.appendAsLeader(producerBatch(2, 0, 4), 0);
    expect(log.segmentInfo.length).toBeGreaterThan(3);
    await log.close();

    log = await PartitionLog.open(dir.path, { config: { segmentBytes: 300 } });
    expect(log.producers.entry(1)?.batches.map((b) => b.firstSequence)).toEqual([10, 12, 14, 16, 18]);
    expect(await log.appendAsLeader(producerBatch(2, 0, 4), 0)).toMatchObject({
      baseOffset: last.baseOffset,
      duplicate: true,
    });
    expect((await log.appendAsLeader(producerBatch(1, 20, 2), 0)).duplicate).toBeUndefined();
    await expect(log.appendAsLeader(producerBatch(1, 30, 2), 0)).rejects.toBeInstanceOf(
      OutOfOrderSequenceError,
    );
  });

  it('applies follower appends, so a follower that becomes leader knows every producer', async () => {
    log = await PartitionLog.open(dir.path);
    const replicated = producerBatch(4, 0, 2);
    stampBatch(replicated, 0, 3);
    await log.appendAsFollower(replicated);
    expect(await log.appendAsLeader(producerBatch(4, 0, 2), 4)).toMatchObject({
      baseOffset: 0,
      duplicate: true,
    });
    expect((await log.appendAsLeader(producerBatch(4, 2, 1), 4)).baseOffset).toBe(2);
  });

  it('forgets truncated batches, so a producer resending one appends it again', async () => {
    log = await PartitionLog.open(dir.path);
    await log.appendAsLeader(producerBatch(1, 0, 2), 0);
    await log.appendAsLeader(producerBatch(1, 2, 2), 0);
    await log.truncateTo(2);
    expect(log.producers.entry(1)?.batches.map((b) => b.firstSequence)).toEqual([0]);
    const resent = await log.appendAsLeader(producerBatch(1, 2, 2), 1);
    expect(resent).toMatchObject({ baseOffset: 2 });
    expect(resent.duplicate).toBeUndefined();

    await log.truncateFullyAndStartAt(10);
    expect(log.producers.producerCount).toBe(0);
  });
});

describe('Segment.headers', () => {
  it('walks every batch header whatever the chunk size', async () => {
    const dir = await tempDir();
    try {
      const log = await PartitionLog.open(dir.path);
      for (let i = 0; i < 12; i++) await log.appendAsLeader(producerBatch(i + 1, 0, 1 + (i % 3) * 5), 0);
      await log.close();
      const opened = await Segment.open(dir.path, 0, {
        indexIntervalBytes: 4096,
        recover: false,
        active: true,
        createdAtMs: 0,
      });
      const segment = opened.segment;
      try {
        const data = await readFile(join(dir.path, '00000000000000000000.log'));
        const expected = [...scanBatches(data)].map((b) => b.header.baseOffset);
        expect(expected).toHaveLength(12);
        for (const chunk of [60, 61, 97, 250, 1 << 20]) {
          const seen: number[] = [];
          for await (const h of segment.headers(chunk)) seen.push(h.baseOffset);
          expect(seen, `chunk ${chunk}`).toEqual(expected);
        }
      } finally {
        await segment.close();
      }
    } finally {
      await dir.cleanup();
    }
  });
});
