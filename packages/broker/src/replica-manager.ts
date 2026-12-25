import type { Logger } from '@tributary/common';
import {
  CONSUMER_REPLICA_ID,
  CorruptRecordBatchError,
  ErrorCode,
  type FetchPartitionResponse,
  type FetchRequest,
  type FetchResponse,
  type OffsetsForLeaderEpochResponse,
  type ProducePartitionResponse,
  type ProduceRequest,
  type ProduceResponse,
} from '@tributary/protocol';
import { OffsetOutOfRangeError, OutOfOrderSequenceError } from '@tributary/storage';
import type { MetadataCache } from './metadata/metadata-cache.js';
import type { Partition } from './partition.js';
import { DelayedOperation, Purgatory } from './purgatory.js';

export const fetchKey = {
  /** Consumer fetches wait for the high watermark. */
  highWatermark: (topic: string, partition: number) => `hw:${topic}:${partition}`,
  /** Follower fetches wait for the log end offset. */
  logEnd: (topic: string, partition: number) => `leo:${topic}:${partition}`,
};

const emptyFetchPartition = (partition: number, errorCode: ErrorCode): FetchPartitionResponse => ({
  partition,
  errorCode,
  highWatermark: -1,
  logStartOffset: -1,
  logEndOffset: -1,
  records: Buffer.alloc(0),
});

interface FetchRead {
  response: FetchResponse;
  bytes: number;
  hasError: boolean;
}

/** Owns the partitions this broker hosts and runs Produce and Fetch against them. */
export class ReplicaManager {
  private readonly partitions = new Map<string, Partition>();
  readonly fetchPurgatory = new Purgatory();
  /** acks=all produces wait here until the high watermark covers them. */
  readonly producePurgatory = new Purgatory();
  private isrTimer: NodeJS.Timeout | undefined;

  constructor(
    readonly brokerId: number,
    private readonly metadata: MetadataCache,
    private readonly logger: Logger,
  ) {}

  /** Checks every led partition for lagging followers every half replica.lag.time.max.ms. */
  startIsrChecks(replicaLagTimeMaxMs: number): void {
    this.stopIsrChecks();
    this.isrTimer = setInterval(
      () => {
        for (const p of this.partitions.values()) if (p.isLeader) p.maybeShrinkIsr();
      },
      Math.max(50, Math.floor(replicaLagTimeMaxMs / 2)),
    );
    this.isrTimer.unref();
  }

  stopIsrChecks(): void {
    if (this.isrTimer) clearInterval(this.isrTimer);
    this.isrTimer = undefined;
  }

  add(partition: Partition): void {
    this.partitions.set(partition.key, partition);
  }

  remove(topic: string, partition: number): Partition | undefined {
    const key = `${topic}:${partition}`;
    const p = this.partitions.get(key);
    this.partitions.delete(key);
    return p;
  }

  get(topic: string, partition: number): Partition | undefined {
    return this.partitions.get(`${topic}:${partition}`);
  }

  all(): Partition[] {
    return [...this.partitions.values()];
  }

  /** The error for a partition this broker cannot serve as leader, or NONE. */
  private leaderError(topic: string, partition: number): ErrorCode {
    const p = this.get(topic, partition);
    if (p) return p.isLeader ? ErrorCode.NONE : ErrorCode.NOT_LEADER_OR_FOLLOWER;
    return this.metadata.partition(topic, partition)
      ? ErrorCode.NOT_LEADER_OR_FOLLOWER
      : ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
  }

  /** Hooks the partitions call when their log end or high watermark moves. */
  readonly hooks = {
    onAppend: (p: Partition) => this.fetchPurgatory.checkAndComplete(fetchKey.logEnd(p.topic, p.partition)),
    onHighWatermark: (p: Partition) => {
      const key = fetchKey.highWatermark(p.topic, p.partition);
      this.fetchPurgatory.checkAndComplete(key);
      this.producePurgatory.checkAndComplete(key);
    },
    onLeadershipChange: (p: Partition) => {
      const hw = fetchKey.highWatermark(p.topic, p.partition);
      this.producePurgatory.checkAndComplete(hw);
      this.fetchPurgatory.checkAndComplete(hw);
      this.fetchPurgatory.checkAndComplete(fetchKey.logEnd(p.topic, p.partition));
    },
  };

  /**
   * Appends every batch. All appends start synchronously in request order, so pipelined requests on one
   * connection keep their order within each partition.
   */
  async produce(req: ProduceRequest): Promise<ProduceResponse> {
    const pending = req.topics.map((t) => ({
      topic: t.topic,
      partitions: t.partitions.map((pd): Promise<ProducePartitionResponse> => {
        const fail = (
          errorCode: ErrorCode,
          errorMessage: string | null = null,
        ): ProducePartitionResponse => ({
          partition: pd.partition,
          errorCode,
          baseOffset: -1,
          logStartOffset: -1,
          errorMessage,
        });
        const error = this.leaderError(t.topic, pd.partition);
        if (error !== ErrorCode.NONE) return Promise.resolve(fail(error));
        const partition = this.get(t.topic, pd.partition) as Partition;
        if (req.acks === -1 && !partition.hasEnoughInsyncReplicas()) {
          const isr = partition.currentState.isr;
          const min = partition.effectiveMinInsyncReplicas;
          return Promise.resolve(
            fail(
              ErrorCode.NOT_ENOUGH_REPLICAS,
              `${t.topic}-${pd.partition} has ${isr.length} in-sync replica(s) (broker ${isr.join(', ')}); ` +
                `acks=all needs min.insync.replicas=${min}`,
            ),
          );
        }
        let append;
        try {
          append = partition.appendAsLeader(pd.records);
        } catch (err) {
          if (err instanceof CorruptRecordBatchError) {
            return Promise.resolve(fail(ErrorCode.CORRUPT_MESSAGE, err.message));
          }
          throw err;
        }
        return append.then(
          (result) => ({
            partition: pd.partition,
            errorCode: ErrorCode.NONE,
            baseOffset: result.baseOffset,
            logStartOffset: partition.logStartOffset,
            errorMessage: null,
          }),
          (err: unknown) => {
            if (err instanceof OutOfOrderSequenceError) {
              this.logger.warn(
                { topic: t.topic, partition: pd.partition, err: err.message },
                'out of order sequence',
              );
              return fail(ErrorCode.OUT_OF_ORDER_SEQUENCE, err.message);
            }
            this.logger.error({ err, topic: t.topic, partition: pd.partition }, 'append failed');
            return fail(ErrorCode.INVALID_REQUEST, (err as Error).message);
          },
        );
      }),
    }));
    const topics = await Promise.all(
      pending.map(async (t) => ({ topic: t.topic, partitions: await Promise.all(t.partitions) })),
    );
    const response: ProduceResponse = { errorCode: ErrorCode.NONE, topics };
    if (req.acks !== -1) return response;
    // acks=all: answer once the high watermark covers every appended batch, or at timeoutMs.
    const required = new Map<ProducePartitionResponse, RequiredOffset>();
    const keys: string[] = [];
    for (const t of topics) {
      for (const result of t.partitions) {
        if (result.errorCode !== ErrorCode.NONE) continue;
        const partition = this.get(t.topic, result.partition) as Partition;
        const count = this.recordCount(req, t.topic, result.partition);
        required.set(result, {
          partition,
          leaderEpoch: partition.leaderEpoch,
          offset: result.baseOffset + count,
        });
        keys.push(fetchKey.highWatermark(t.topic, result.partition));
      }
    }
    if (required.size === 0) return response;
    await new Promise<void>((resolve, reject) => {
      const op = new DelayedProduce(required, resolve);
      this.producePurgatory.tryCompleteElseWatch(op, keys, req.timeoutMs).catch(reject);
    });
    return response;
  }

  private recordCount(req: ProduceRequest, topic: string, partition: number): number {
    const records = req.topics
      .find((t) => t.topic === topic)
      ?.partitions.find((p) => p.partition === partition)?.records;
    return records ? records.readInt32BE(56) : 1;
  }

  /** OffsetsForLeaderEpoch: where each requested epoch ends in this leader's log. */
  offsetsForLeaderEpoch(req: {
    topics: {
      topic: string;
      partitions: { partition: number; currentLeaderEpoch: number; leaderEpoch: number }[];
    }[];
  }): OffsetsForLeaderEpochResponse {
    return {
      errorCode: ErrorCode.NONE,
      topics: req.topics.map((t) => ({
        topic: t.topic,
        partitions: t.partitions.map((p) => {
          const fail = (errorCode: ErrorCode) => ({
            partition: p.partition,
            errorCode,
            leaderEpoch: -1,
            endOffset: -1,
          });
          const error = this.leaderError(t.topic, p.partition);
          if (error !== ErrorCode.NONE) return fail(error);
          const partition = this.get(t.topic, p.partition) as Partition;
          if (p.currentLeaderEpoch >= 0 && p.currentLeaderEpoch !== partition.leaderEpoch) {
            return fail(
              p.currentLeaderEpoch < partition.leaderEpoch
                ? ErrorCode.FENCED_LEADER_EPOCH
                : ErrorCode.NOT_LEADER_OR_FOLLOWER,
            );
          }
          const end = partition.log.epochs.endOffsetFor(p.leaderEpoch, partition.logEndOffset);
          return {
            partition: p.partition,
            errorCode: ErrorCode.NONE,
            leaderEpoch: end.epoch,
            endOffset: end.endOffset,
          };
        }),
      })),
    };
  }

  private async readForFetch(req: FetchRequest): Promise<FetchRead> {
    const isFollower = req.replicaId !== CONSUMER_REPLICA_ID;
    let bytes = 0;
    let hasError = false;
    const topics: FetchResponse['topics'] = [];
    for (const t of req.topics) {
      const partitions: FetchPartitionResponse[] = [];
      for (const pr of t.partitions) {
        const error = this.leaderError(t.topic, pr.partition);
        if (error !== ErrorCode.NONE) {
          hasError = true;
          partitions.push(emptyFetchPartition(pr.partition, error));
          continue;
        }
        const partition = this.get(t.topic, pr.partition) as Partition;
        if (pr.currentLeaderEpoch >= 0 && pr.currentLeaderEpoch !== partition.leaderEpoch) {
          hasError = true;
          partitions.push(
            emptyFetchPartition(
              pr.partition,
              pr.currentLeaderEpoch < partition.leaderEpoch
                ? ErrorCode.FENCED_LEADER_EPOCH
                : ErrorCode.NOT_LEADER_OR_FOLLOWER,
            ),
          );
          continue;
        }
        if (isFollower) partition.recordFollowerFetch(req.replicaId, pr.fetchOffset);
        const base = {
          partition: pr.partition,
          highWatermark: partition.highWatermark,
          logStartOffset: partition.logStartOffset,
          logEndOffset: partition.logEndOffset,
        };
        const remaining = req.maxBytes - bytes;
        if (remaining <= 0 && bytes > 0) {
          partitions.push({ ...base, errorCode: ErrorCode.NONE, records: Buffer.alloc(0) });
          continue;
        }
        try {
          const limit = Math.max(1, Math.min(pr.partitionMaxBytes, remaining));
          const { records } = await partition.read(
            pr.fetchOffset,
            limit,
            isFollower ? 'logEnd' : 'highWatermark',
          );
          bytes += records.length;
          partitions.push({ ...base, errorCode: ErrorCode.NONE, records });
        } catch (err) {
          if (!(err instanceof OffsetOutOfRangeError)) throw err;
          hasError = true;
          partitions.push({ ...base, errorCode: ErrorCode.OFFSET_OUT_OF_RANGE, records: Buffer.alloc(0) });
        }
      }
      topics.push({ topic: t.topic, partitions });
    }
    return { response: { errorCode: ErrorCode.NONE, topics }, bytes, hasError };
  }

  /**
   * Answers at once when minBytes is met, maxWaitMs is 0 or a partition has an error; otherwise parks the
   * fetch until data arrives or maxWaitMs passes, then answers with whatever exists.
   */
  async fetch(req: FetchRequest): Promise<FetchResponse> {
    const first = await this.readForFetch(req);
    const partitionCount = req.topics.reduce((n, t) => n + t.partitions.length, 0);
    if (
      req.maxWaitMs <= 0 ||
      first.bytes >= Math.max(1, req.minBytes) ||
      first.hasError ||
      partitionCount === 0
    ) {
      return first.response;
    }
    const isFollower = req.replicaId !== CONSUMER_REPLICA_ID;
    const keys = req.topics.flatMap((t) =>
      t.partitions.map((p) =>
        isFollower ? fetchKey.logEnd(t.topic, p.partition) : fetchKey.highWatermark(t.topic, p.partition),
      ),
    );
    return new Promise<FetchResponse>((resolve, reject) => {
      const op = new DelayedFetch(this, req, resolve, reject);
      this.fetchPurgatory.tryCompleteElseWatch(op, keys, req.maxWaitMs).catch(reject);
    });
  }

  /** @internal used by DelayedFetch */
  read(req: FetchRequest): Promise<FetchRead> {
    return this.readForFetch(req);
  }
}

class DelayedFetch extends DelayedOperation {
  private last: FetchRead | undefined;

  constructor(
    private readonly manager: ReplicaManager,
    private readonly req: FetchRequest,
    private readonly resolve: (res: FetchResponse) => void,
    private readonly reject: (err: unknown) => void,
  ) {
    super();
  }

  protected async canComplete(): Promise<boolean> {
    this.last = await this.manager.read(this.req);
    return this.last.bytes >= Math.max(1, this.req.minBytes) || this.last.hasError;
  }

  protected async onComplete(expired: boolean): Promise<void> {
    const result = expired || !this.last ? await this.manager.read(this.req) : this.last;
    this.resolve(result.response);
  }

  protected override onError(err: unknown): void {
    this.reject(err);
  }
}

interface RequiredOffset {
  partition: Partition;
  leaderEpoch: number;
  /** The high watermark must reach this (the offset after the batch). */
  offset: number;
}

/** An acks=all produce waiting for the high watermark to pass each appended batch. */
class DelayedProduce extends DelayedOperation {
  constructor(
    private readonly required: Map<ProducePartitionResponse, RequiredOffset>,
    private readonly resolve: () => void,
  ) {
    super();
  }

  private lostLeadership(r: RequiredOffset): boolean {
    return !r.partition.isLeader || r.partition.leaderEpoch !== r.leaderEpoch;
  }

  protected canComplete(): boolean {
    for (const r of this.required.values()) {
      if (!this.lostLeadership(r) && r.partition.highWatermark < r.offset) return false;
    }
    return true;
  }

  protected onComplete(): void {
    for (const [result, r] of this.required) {
      if (this.lostLeadership(r)) {
        result.errorCode = ErrorCode.NOT_LEADER_OR_FOLLOWER;
        result.errorMessage = 'leadership moved before the batch reached every in-sync replica';
        result.baseOffset = -1;
      } else if (r.partition.highWatermark < r.offset) {
        result.errorCode = ErrorCode.REQUEST_TIMED_OUT;
        result.errorMessage = 'the batch did not reach every in-sync replica within timeoutMs';
        result.baseOffset = -1;
      }
    }
    this.resolve();
  }
}
