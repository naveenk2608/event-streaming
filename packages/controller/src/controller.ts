import { randomUUID } from 'node:crypto';
import type { Redis } from 'ioredis';
import { SerialQueue, type Logger } from '@tributary/common';
import {
  ApiKey,
  decodeJson,
  encodeJson,
  ErrorCode,
  leaderAndIsrResponseSchema,
  updateMetadataResponseSchema,
  type BrokerInfo,
  type CreateTopicsResponse,
  type LeaderAndIsrRequest,
  type TopicResult,
  type UpdateMetadataRequest,
} from '@tributary/protocol';
import { assignReplicas } from './assignment.js';
import { liveBrokers } from './heartbeat.js';
import { ControllerLease } from './lease.js';
import {
  StaleControllerEpochError,
  type MetadataStore,
  type PartitionRow,
  type TopicRow,
} from './metadata-store.js';
import type { RedisKeys } from './redis-keys.js';
import { parseTopicConfig } from './topic-config.js';

export interface ControllerTimings {
  /** Lease TTL: how long a dead controller can block leader changes. Default 10 000 ms. */
  leaseMs: number;
  /** How often the holder renews. Default 3 000 ms. */
  leaseRenewMs: number;
  /** How often non-controllers try to take the lease. Default 2 000 ms. */
  electionIntervalMs: number;
  /** How often the controller checks broker heartbeats. Default 1 000 ms. */
  livenessCheckMs: number;
  /** Timeout for controller-to-broker requests. Default 5 000 ms. */
  requestTimeoutMs: number;
}

export const DEFAULT_CONTROLLER_TIMINGS: ControllerTimings = {
  leaseMs: 10_000,
  leaseRenewMs: 3_000,
  electionIntervalMs: 2_000,
  livenessCheckMs: 1_000,
  requestTimeoutMs: 5_000,
};

/** How the controller reaches brokers; the broker implements it with client connections. */
export interface BrokerTransport {
  send(broker: BrokerInfo, apiKey: number, body: Buffer, timeoutMs: number): Promise<Buffer>;
}

export interface ControllerOptions {
  brokerId: number;
  store: MetadataStore;
  redis: Redis;
  keys: RedisKeys;
  transport: BrokerTransport;
  logger: Logger;
  timings?: Partial<ControllerTimings>;
  /** default.replication.factor for CreateTopics requests that omit it. */
  defaultReplicationFactor?: number;
  random?: () => number;
  onActiveChange?: (active: boolean, epoch: number) => void;
}

export interface CreateTopicSpec {
  name: string;
  partitions: number;
  replicationFactor?: number;
  config: Record<string, unknown>;
}

const partitionKey = (topic: string, partition: number): string => `${topic}\u0000${partition}`;

/**
 * The controller (docs/PLAN.md, "Cluster metadata and controller"). One broker at a time holds the Redis
 * lease; it makes every metadata write to PostgreSQL under its controller epoch and tells brokers which
 * partitions they lead or follow. Controller work runs one event at a time.
 */
export class Controller {
  private readonly lease: ControllerLease;
  private readonly timings: ControllerTimings;
  private readonly queue = new SerialQueue();
  private active = false;
  private epoch = -1;
  private stopped = true;
  private electionTimer: NodeJS.Timeout | undefined;
  private renewTimer: NodeJS.Timeout | undefined;
  private livenessTimer: NodeJS.Timeout | undefined;
  private livenessRunning = false;

  private brokers = new Map<number, BrokerInfo>();
  private live = new Set<number>();
  private topics = new Map<string, TopicRow>();
  private partitions = new Map<string, PartitionRow>();
  private readonly resync = new Set<number>();

  /** Test-only fault injection: runs after the lease check, before the action (simulates a pause there). */
  readonly testHooks: { beforeAction?: (action: string) => Promise<void> } = {};

  constructor(private readonly options: ControllerOptions) {
    this.timings = { ...DEFAULT_CONTROLLER_TIMINGS, ...options.timings };
    this.lease = new ControllerLease(
      options.redis,
      options.keys.controller,
      String(options.brokerId),
      this.timings.leaseMs,
    );
  }

  private get log(): Logger {
    return this.options.logger;
  }

  /** True while this broker holds the lease and acts as controller. */
  get isActive(): boolean {
    return this.active && this.lease.isHeld();
  }

  /** The epoch this broker got when it last won the lease (−1 if never). */
  get controllerEpoch(): number {
    return this.epoch;
  }

  /** Starts competing for the lease. */
  start(): void {
    this.stopped = false;
    this.scheduleElection(0);
  }

  private scheduleElection(delayMs: number): void {
    if (this.stopped || this.active) return;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    this.electionTimer = setTimeout(() => void this.attemptElection(), Math.max(0, delayMs));
    this.electionTimer.unref();
  }

  private async attemptElection(): Promise<void> {
    if (this.stopped || this.active) return;
    try {
      if (await this.lease.tryAcquire()) {
        await this.queue.run(() => this.activate());
        return;
      }
      // Try again just after the current lease expires, so a dead controller is replaced within one lease.
      const ttl = await this.lease.keyTtlMs();
      this.scheduleElection(
        ttl > 0 && ttl < this.timings.electionIntervalMs ? ttl + 5 : this.timings.electionIntervalMs,
      );
    } catch (err) {
      this.log.warn({ err }, 'controller election attempt failed');
      this.scheduleElection(this.timings.electionIntervalMs);
    }
  }

  private async activate(): Promise<void> {
    if (this.stopped) {
      await this.lease.release().catch(() => undefined);
      return;
    }
    try {
      this.epoch = await this.options.store.bumpControllerEpoch();
      this.active = true;
      this.renewTimer = setInterval(() => void this.renew(), this.timings.leaseRenewMs);
      this.renewTimer.unref();
      this.log.info({ controllerEpoch: this.epoch }, 'became controller');
      this.options.onActiveChange?.(true, this.epoch);
      await this.loadState();
      await this.syncAll();
      this.livenessTimer = setInterval(() => {
        if (this.livenessRunning || !this.active) return;
        this.livenessRunning = true;
        this.queue
          .run(() => this.checkLiveness())
          .catch((err: unknown) => this.log.error({ err }, 'liveness check failed'))
          .finally(() => {
            this.livenessRunning = false;
          });
      }, this.timings.livenessCheckMs);
      this.livenessTimer.unref();
    } catch (err) {
      this.log.error({ err }, 'controller activation failed');
      this.resign('activation failed');
    }
  }

  private async renew(): Promise<void> {
    if (!this.active) return;
    try {
      if (!(await this.lease.renew())) this.resign('lease lost');
    } catch (err) {
      this.log.warn({ err }, 'lease renewal failed');
      if (!this.lease.isHeld()) this.resign('lease expired while Redis was unreachable');
    }
  }

  /** Stops acting as controller at once and goes back to competing for the lease. */
  private resign(reason: string): void {
    if (!this.active) return;
    this.active = false;
    if (this.renewTimer) clearInterval(this.renewTimer);
    if (this.livenessTimer) clearInterval(this.livenessTimer);
    this.renewTimer = undefined;
    this.livenessTimer = undefined;
    this.lease.forget();
    this.log.warn({ controllerEpoch: this.epoch, reason }, 'stopped being controller');
    this.options.onActiveChange?.(false, this.epoch);
    this.scheduleElection(this.timings.electionIntervalMs);
  }

  /** Every controller action starts here: stop unless the lease is still held by the monotonic clock. */
  private async guard(action: string): Promise<void> {
    if (!this.isActive) {
      if (this.active) this.resign('lease expired');
      throw new NotControllerError();
    }
    if (this.testHooks.beforeAction) await this.testHooks.beforeAction(action);
  }

  private async loadState(): Promise<void> {
    const brokers = await this.options.store.listBrokers();
    this.brokers = new Map(brokers.map((b) => [b.brokerId, b]));
    this.live = await liveBrokers(this.options.redis, this.options.keys, [...this.brokers.keys()]);
    const state = await this.options.store.loadState();
    this.topics = new Map(state.topics.map((t) => [t.name, t]));
    this.partitions = new Map(state.partitions.map((p) => [partitionKey(p.topic, p.partition), p]));
  }

  private liveBrokerInfos(): BrokerInfo[] {
    return [...this.live]
      .sort((a, b) => a - b)
      .flatMap((id) => {
        const b = this.brokers.get(id);
        return b ? [b] : [];
      });
  }

  private leaderAndIsrBody(
    rows: PartitionRow[],
    deletes: { topic: string; partition: number }[] = [],
  ): LeaderAndIsrRequest {
    return {
      controllerId: this.options.brokerId,
      controllerEpoch: this.epoch,
      partitions: rows.map((p) => {
        const topic = this.topics.get(p.topic);
        return {
          topic: p.topic,
          partition: p.partition,
          topicId: topic?.topicId ?? '',
          leader: p.leader,
          leaderEpoch: p.leaderEpoch,
          isr: p.isr,
          replicas: p.replicas,
          partitionEpoch: p.partitionEpoch,
          config: (topic?.config ?? {}) as Record<string, string | number | boolean>,
        };
      }),
      deletePartitions: deletes,
    };
  }

  private metadataBody(): UpdateMetadataRequest {
    const byTopic = new Map<string, PartitionRow[]>();
    for (const p of this.partitions.values()) byTopic.set(p.topic, [...(byTopic.get(p.topic) ?? []), p]);
    return {
      controllerId: this.options.brokerId,
      controllerEpoch: this.epoch,
      brokers: this.liveBrokerInfos(),
      topics: [...this.topics.values()].map((t) => ({
        name: t.name,
        topicId: t.topicId,
        replicationFactor: t.replicationFactor,
        config: t.config as Record<string, string | number | boolean>,
        partitions: (byTopic.get(t.name) ?? [])
          .sort((a, b) => a.partition - b.partition)
          .map((p) => ({
            partition: p.partition,
            errorCode: ErrorCode.NONE,
            leader: p.leader,
            leaderEpoch: p.leaderEpoch,
            replicas: p.replicas,
            isr: p.isr,
            partitionEpoch: p.partitionEpoch,
          })),
      })),
    };
  }

  /** Sends one request; a STALE_CONTROLLER_EPOCH answer means another controller took over. */
  private async sendTo(
    brokerId: number,
    apiKey: number,
    body: unknown,
    parse: (b: Buffer) => { errorCode: number },
  ): Promise<number> {
    const broker = this.brokers.get(brokerId);
    if (!broker) return ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
    try {
      const res = parse(
        await this.options.transport.send(broker, apiKey, encodeJson(body), this.timings.requestTimeoutMs),
      );
      if (res.errorCode === ErrorCode.STALE_CONTROLLER_EPOCH) {
        this.resign(`broker ${brokerId} has seen a newer controller epoch`);
      } else if (res.errorCode === ErrorCode.NONE) {
        this.resync.delete(brokerId);
      }
      return res.errorCode;
    } catch (err) {
      this.log.warn({ err, brokerId, apiKey }, 'controller request failed; will resync the broker');
      this.resync.add(brokerId);
      return ErrorCode.REQUEST_TIMED_OUT;
    }
  }

  private sendLeaderAndIsr(
    brokerId: number,
    rows: PartitionRow[],
    deletes: { topic: string; partition: number }[] = [],
  ): Promise<number> {
    return this.sendTo(brokerId, ApiKey.LeaderAndIsr, this.leaderAndIsrBody(rows, deletes), (b) =>
      decodeJson(leaderAndIsrResponseSchema, b, 'LeaderAndIsr response'),
    );
  }

  private partitionsOf(brokerId: number): PartitionRow[] {
    return [...this.partitions.values()].filter((p) => p.replicas.includes(brokerId));
  }

  /**
   * Sends UpdateMetadata with the full snapshot to every live broker, stamped with this controller's
   * epoch, and returns each broker's error code. Public so tests can show brokers fence a stale controller.
   */
  async pushMetadata(): Promise<Map<number, number>> {
    const body = this.metadataBody();
    const ids = [...this.live];
    const codes = await Promise.all(
      ids.map((id) =>
        this.sendTo(id, ApiKey.UpdateMetadata, body, (b) =>
          decodeJson(updateMetadataResponseSchema, b, 'UpdateMetadata response'),
        ),
      ),
    );
    return new Map(ids.map((id, i) => [id, codes[i] as number]));
  }

  /** Full sync after winning the lease: every live broker's partitions, then metadata to everyone. */
  private async syncAll(): Promise<void> {
    await this.guard('sync');
    await Promise.all([...this.live].map((id) => this.sendLeaderAndIsr(id, this.partitionsOf(id))));
    await this.pushMetadata();
  }

  private async checkLiveness(): Promise<void> {
    if (!this.active) return;
    if (!this.lease.isHeld()) {
      this.resign('lease expired');
      return;
    }
    const brokers = await this.options.store.listBrokers();
    this.brokers = new Map(brokers.map((b) => [b.brokerId, b]));
    const nowLive = await liveBrokers(this.options.redis, this.options.keys, [...this.brokers.keys()]);
    const joined = [...nowLive].filter((id) => !this.live.has(id));
    const left = [...this.live].filter((id) => !nowLive.has(id));
    const resync = [...this.resync].filter((id) => nowLive.has(id) && !joined.includes(id));
    if (joined.length === 0 && left.length === 0 && resync.length === 0) return;
    await this.guard('liveness');
    this.live = nowLive;
    if (joined.length > 0 || left.length > 0)
      this.log.info({ joined, left, live: [...nowLive] }, 'broker liveness changed');
    await Promise.all([...joined, ...resync].map((id) => this.sendLeaderAndIsr(id, this.partitionsOf(id))));
    await this.pushMetadata();
  }

  /** CreateTopics: validate, assign replicas, write PostgreSQL under the epoch fence, then tell brokers. */
  createTopics(specs: CreateTopicSpec[]): Promise<CreateTopicsResponse> {
    return this.queue.run(async () => {
      if (!this.isActive) return { errorCode: ErrorCode.NOT_CONTROLLER, topics: [] };
      const results: TopicResult[] = [];
      const changed: PartitionRow[] = [];
      for (const spec of specs) {
        const result = await this.createTopic(spec, changed);
        results.push(result);
        if (result.errorCode === ErrorCode.NOT_CONTROLLER) {
          return { errorCode: ErrorCode.NOT_CONTROLLER, topics: [] };
        }
      }
      if (changed.length > 0) {
        const byBroker = new Map<number, PartitionRow[]>();
        for (const p of changed) for (const r of p.replicas) byBroker.set(r, [...(byBroker.get(r) ?? []), p]);
        await Promise.all(
          [...byBroker]
            .filter(([id]) => this.live.has(id))
            .map(([id, rows]) => this.sendLeaderAndIsr(id, rows)),
        );
        await this.pushMetadata();
      }
      return { errorCode: ErrorCode.NONE, topics: results };
    });
  }

  private async createTopic(spec: CreateTopicSpec, changed: PartitionRow[]): Promise<TopicResult> {
    const fail = (errorCode: number, errorMessage: string | null = null): TopicResult => ({
      name: spec.name,
      errorCode,
      errorMessage,
    });
    try {
      await this.guard('createTopic');
    } catch {
      return fail(ErrorCode.NOT_CONTROLLER);
    }
    if (this.topics.has(spec.name)) return fail(ErrorCode.TOPIC_ALREADY_EXISTS);
    const replicationFactor = spec.replicationFactor ?? this.options.defaultReplicationFactor ?? 3;
    let config;
    try {
      config = parseTopicConfig(spec.config);
    } catch (err) {
      return fail(ErrorCode.INVALID_REQUEST, (err as Error).message);
    }
    let assignment: number[][];
    try {
      assignment = assignReplicas([...this.live], spec.partitions, replicationFactor, this.options.random);
    } catch (err) {
      return fail(ErrorCode.INVALID_REQUEST, (err as Error).message);
    }
    const topic: TopicRow = {
      name: spec.name,
      topicId: randomUUID(),
      partitionCount: spec.partitions,
      replicationFactor,
      config,
    };
    const rows: PartitionRow[] = assignment.map((replicas, partition) => ({
      topic: spec.name,
      partition,
      replicas,
      leader: replicas[0] as number,
      leaderEpoch: 0,
      isr: [...replicas],
      partitionEpoch: 0,
    }));
    try {
      await this.options.store.withControllerEpoch(this.epoch, (client) =>
        this.options.store.insertTopic(client, topic, rows),
      );
    } catch (err) {
      if (err instanceof StaleControllerEpochError) {
        this.log.warn(
          { ownEpoch: err.ownEpoch, currentEpoch: err.currentEpoch },
          'PostgreSQL rejected a write from a stale controller epoch',
        );
        this.resign(err.message);
        return fail(ErrorCode.NOT_CONTROLLER);
      }
      if ((err as { code?: string }).code === '23505') return fail(ErrorCode.TOPIC_ALREADY_EXISTS);
      throw err;
    }
    this.topics.set(topic.name, topic);
    for (const r of rows) this.partitions.set(partitionKey(r.topic, r.partition), r);
    changed.push(...rows);
    this.log.info(
      { topic: spec.name, partitions: spec.partitions, replicationFactor, assignment },
      'created topic',
    );
    return fail(ErrorCode.NONE);
  }

  /** DeleteTopics: remove from PostgreSQL under the epoch fence, then tell replicas to delete their logs. */
  deleteTopics(names: string[]): Promise<CreateTopicsResponse> {
    return this.queue.run(async () => {
      if (!this.isActive) return { errorCode: ErrorCode.NOT_CONTROLLER, topics: [] };
      const results: TopicResult[] = [];
      const deletes = new Map<number, { topic: string; partition: number }[]>();
      for (const name of names) {
        try {
          await this.guard('deleteTopic');
        } catch {
          return { errorCode: ErrorCode.NOT_CONTROLLER, topics: [] };
        }
        if (!this.topics.has(name)) {
          results.push({ name, errorCode: ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, errorMessage: null });
          continue;
        }
        try {
          await this.options.store.withControllerEpoch(this.epoch, (client) =>
            this.options.store.deleteTopic(client, name),
          );
        } catch (err) {
          if (err instanceof StaleControllerEpochError) {
            this.log.warn(
              { ownEpoch: err.ownEpoch, currentEpoch: err.currentEpoch },
              'PostgreSQL rejected a write from a stale controller epoch',
            );
            this.resign(err.message);
            return { errorCode: ErrorCode.NOT_CONTROLLER, topics: [] };
          }
          throw err;
        }
        for (const p of [...this.partitions.values()].filter((x) => x.topic === name)) {
          this.partitions.delete(partitionKey(p.topic, p.partition));
          for (const r of p.replicas)
            deletes.set(r, [...(deletes.get(r) ?? []), { topic: p.topic, partition: p.partition }]);
        }
        this.topics.delete(name);
        results.push({ name, errorCode: ErrorCode.NONE, errorMessage: null });
        this.log.info({ topic: name }, 'deleted topic');
      }
      await Promise.all(
        [...deletes].filter(([id]) => this.live.has(id)).map(([id, d]) => this.sendLeaderAndIsr(id, [], d)),
      );
      await this.pushMetadata();
      return { errorCode: ErrorCode.NONE, topics: results };
    });
  }

  /** Graceful stop: finishes queued work and releases the lease so another broker takes over at once. */
  async stop(): Promise<void> {
    this.stopped = true;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    await this.queue.drain();
    const wasActive = this.active;
    this.active = false;
    if (this.renewTimer) clearInterval(this.renewTimer);
    if (this.livenessTimer) clearInterval(this.livenessTimer);
    if (wasActive) await this.lease.release().catch(() => undefined);
  }

  /** Abrupt stop for crash tests: timers die, the lease is left to expire on its own. */
  crash(): void {
    this.stopped = true;
    this.active = false;
    for (const t of [this.electionTimer, this.renewTimer, this.livenessTimer]) {
      if (t) clearTimeout(t);
    }
    this.lease.forget();
  }
}

export class NotControllerError extends Error {
  constructor() {
    super('This broker is not the controller');
    this.name = 'NotControllerError';
  }
}
