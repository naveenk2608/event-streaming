import type { RecordBatchHeader } from '@tributary/protocol';

/** One batch an idempotent producer wrote: its sequence range and where it landed in the log. */
export interface ProducerBatch {
  firstSequence: number;
  lastSequence: number;
  baseOffset: number;
  lastOffset: number;
}

export interface ProducerEntry {
  producerEpoch: number;
  /** The newest batches, oldest first; at most ProducerStateManager.MAX_BATCHES. */
  batches: ProducerBatch[];
}

/** A batch from an idempotent producer that skips sequence numbers or carries an old epoch. */
export class OutOfOrderSequenceError extends Error {
  constructor(
    readonly producerId: number,
    message: string,
  ) {
    super(`Producer ${producerId}: ${message}`);
    this.name = 'OutOfOrderSequenceError';
  }
}

/** Sequences are int32 and wrap from 2^31 − 1 back to 0. */
const SEQUENCE_SPACE = 2 ** 31;
// lastOffsetDelta, not recordCount: compaction can remove records from a batch but keeps its range.
const lastSequenceOf = (h: RecordBatchHeader): number =>
  (h.baseSequence + h.lastOffsetDelta) % SEQUENCE_SPACE;
const nextSequence = (s: number): number => (s + 1) % SEQUENCE_SPACE;

/**
 * Idempotent-producer state for one partition (docs/PLAN.md, "Producer"): the last five batches each
 * producer wrote. A retried batch that matches one of them is a duplicate and gets its original offsets
 * back; a batch that does not continue the producer's sequence is rejected. Every batch carries its
 * producer fields, so the state is rebuilt from batch headers on startup and after truncation, and kept
 * current on followers by applying every replicated batch.
 */
export class ProducerStateManager {
  static readonly MAX_BATCHES = 5;
  private readonly producers = new Map<number, ProducerEntry>();

  /**
   * Checks a batch about to be appended as leader. Returns the earlier batch it duplicates, or undefined
   * when it should be appended. Throws OutOfOrderSequenceError for a gap, an unknown producer that does not
   * start at sequence 0, or an epoch older than the producer's current one.
   */
  check(header: RecordBatchHeader): ProducerBatch | undefined {
    if (header.producerId < 0) return undefined;
    const entry = this.producers.get(header.producerId);
    if (!entry || header.producerEpoch > entry.producerEpoch) {
      if (header.baseSequence !== 0) {
        throw new OutOfOrderSequenceError(
          header.producerId,
          `sequence ${header.baseSequence} from an unknown producer or epoch (expected 0)`,
        );
      }
      return undefined;
    }
    if (header.producerEpoch < entry.producerEpoch) {
      throw new OutOfOrderSequenceError(
        header.producerId,
        `epoch ${header.producerEpoch} is older than the current epoch ${entry.producerEpoch}`,
      );
    }
    const last = lastSequenceOf(header);
    const duplicate = entry.batches.find(
      (b) => b.firstSequence === header.baseSequence && b.lastSequence === last,
    );
    if (duplicate) return duplicate;
    const newest = entry.batches[entry.batches.length - 1];
    const expected = newest ? nextSequence(newest.lastSequence) : 0;
    if (header.baseSequence !== expected) {
      throw new OutOfOrderSequenceError(
        header.producerId,
        `sequence ${header.baseSequence} does not follow ${newest?.lastSequence ?? 'nothing'} (expected ${expected})`,
      );
    }
    return undefined;
  }

  /** Records a batch now in the log (as leader or follower), with its final baseOffset. */
  update(header: RecordBatchHeader): void {
    if (header.producerId < 0) return;
    let entry = this.producers.get(header.producerId);
    if (!entry || header.producerEpoch > entry.producerEpoch) {
      entry = { producerEpoch: header.producerEpoch, batches: [] };
      this.producers.set(header.producerId, entry);
    }
    entry.batches.push({
      firstSequence: header.baseSequence,
      lastSequence: lastSequenceOf(header),
      baseOffset: header.baseOffset,
      lastOffset: header.baseOffset + header.lastOffsetDelta,
    });
    if (entry.batches.length > ProducerStateManager.MAX_BATCHES) entry.batches.shift();
  }

  clear(): void {
    this.producers.clear();
  }

  /** The state kept for one producer, for tests and diagnostics. */
  entry(producerId: number): ProducerEntry | undefined {
    const e = this.producers.get(producerId);
    return e && { producerEpoch: e.producerEpoch, batches: e.batches.map((b) => ({ ...b })) };
  }

  get producerCount(): number {
    return this.producers.size;
  }
}
