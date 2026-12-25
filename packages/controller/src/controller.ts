import { randomUUID } from 'node:crypto';
import { SerialQueue, type Logger } from '@tributary/common';
import {
  ApiKey,
  decodeJson,
  encodeJson,
  ErrorCode,
  leaderAndIsrResponseSchema,
  updateMetadataResponseSchema,
  type AlterPartitionResponse,
  type BrokerInfo,
  type CreateTopicsResponse,
  type InitProducerIdResponse,
  type LeaderAndIsrRequest,
  type TopicResult,
  type UpdateMetadataRequest,
} from '@tributary/protocol';
import { assignReplicas } from './assignment.js';
import type { ControllerCoordination, ControllerElection, ControllerStore } from './coordination.js';
import { GroupCoordinator } from './group-coordinator.js';
import { StaleControllerEpochError, type PartitionRow, type TopicRow } from './metadata-store.js';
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
  /** The lease (PostgreSQL and Redis) or the Raft controller quorum: see leaseCoordination, RaftCoordination. */
  coordination: ControllerCoordination;
  transport: BrokerTransport;
  logger: Logger;
  timings?: Partial<ControllerTimings>;
  /** default.replication.factor for CreateTopics requests that omit it. */
  defaultReplicationFactor?: number;
  /** How long a new group waits for more members before its first assignment. Default 300 ms. */
  initialRebalanceDelayMs?: number;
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

/** A CreateTopics write found the topic already there. */
export class TopicAlreadyExistsError extends Error {
  /** The PostgreSQL unique-violation code, so both stores are handled the same way. */
  readonly code = '23505';
  constructor(name: string) {
    super(`Topic ${name} already exists`);
    this.name = 'TopicAlreadyExistsError';
  }
}

/**
 * The controller (docs/PLAN.md, "Cluster metadata and controller"). One broker at a time is controller:
 * the holder of the Redis lease, or the leader of the Raft controller quorum. It makes every metadata write
 * under its controller epoch and tells brokers which partitions they lead or follow. Controller work runs
 * one event at a time.
 */
export class Controller {
  private readonly lease: ControllerElection;
  private readonly store: ControllerStore;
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
  /** Heartbeat value per live broker; a new value means the broker restarted and lost its state. */
  private incarnations = new Map<number, string>();
  private topics = new Map<string, TopicRow>();
  private partitions = new Map<string, PartitionRow>();
  private readonly resync = new Set<number>();
  /** Requests to one broker go out in order, so it never applies an older snapshot after a newer one. */
  private readonly brokerQueues = new Map<number, SerialQueue>();
  private groupCoordinator: GroupCoordinator | undefined;

  /** Test-only fault injection: runs after the lease check, before the action (simulates a pause there). */
  readonly testHooks: { beforeAction?: (action: string) => Promise<void> } = {};

  constructor(private readonly options: ControllerOptions) {
    this.timings = { ...DEFAULT_CONTROLLER_TIMINGS, ...options.timings };
    this.lease = options.coordination.election;
    this.store = options.coordination.store;
  }

  /** 'lease' or 'raft'. */
  get mode(): 'lease' | 'raft' {
    return this.options.coordination.mode;
  }

  private get log(): Logger {
    return this.options.logger;
  }

  /** True while this broker holds the lease (or leads the quorum) and acts as controller. */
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
      const epoch = await this.lease.tryAcquire();
      if (epoch !== undefined) {
        await this.queue.run(() => this.activate(epoch));
        return;
      }
      this.scheduleElection(await this.lease.retryDelayMs());
    } catch (err) {
      this.log.warn({ err }, 'controller election attempt failed');
      this.scheduleElection(this.timings.electionIntervalMs);
    }
  }

  private async activate(epoch: number): Promise<void> {
    if (this.stopped) {
      await this.lease.release().catch(() => undefined);
      return;
    }
    try {
      this.epoch = epoch;
      this.active = true;
      this.renewTimer = setInterval(() => void this.renew(), this.lease.renewIntervalMs);
      this.renewTimer.unref();
      this.log.info({ controllerEpoch: this.epoch }, 'became controller');
      this.options.onActiveChange?.(true, this.epoch);
      await this.loadState();
      this.groupCoordinator = new GroupCoordinator({
        store: this.store,
        logger: this.log.child({ component: 'group-coordinator' }),
        partitionCount: (topic) => this.topics.get(topic)?.partitionCount,
        controllerEpoch: () => epoch,
        initialRebalanceDelayMs: this.options.initialRebalanceDelayMs,
      });
      this.groupCoordinator.start();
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
      if (!this.lease.isHeld()) this.resign('lease expired while the coordination service was unreachable');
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
    this.groupCoordinator?.stop();
    this.groupCoordinator = undefined;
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
    const { brokers, live } = await this.options.coordination.membership.snapshot();
    this.brokers = new Map(brokers.map((b) => [b.brokerId, b]));
    this.live = new Set([...live.keys()].filter((id) => this.brokers.has(id)));
    this.incarnations = live;
    const state = await this.store.loadState();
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
      liveLeaders: [...new Set(rows.map((p) => p.leader))].flatMap((id) => {
        const b = this.live.has(id) ? this.brokers.get(id) : undefined;
        return b ? [b] : [];
      }),
    };
  }

  private metadataBody(): UpdateMetadataRequest {
    const byTopic = new Map<string, PartitionRow[]>();
    for (const p of this.partitions.values()) byTopic.set(p.topic, [...(byTopic.get(p.topic) ?? []), p]);
    return {
      controllerId: this.options.brokerId,
      controllerEpoch: this.epoch,
      brokers: this.liveBrokerInfos(),
      offlineBrokers: [...this.brokers.values()]
        .filter((b) => !this.live.has(b.brokerId))
        .sort((a, b) => a.brokerId - b.brokerId),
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
    let queue = this.brokerQueues.get(brokerId);
    if (!queue) {
      queue = new SerialQueue();
      this.brokerQueues.set(brokerId, queue);
    }
    return queue.run(() => this.sendNow(brokerId, broker, apiKey, body, parse));
  }

  private async sendNow(
    brokerId: number,
    broker: BrokerInfo,
    apiKey: number,
    body: unknown,
    parse: (b: Buffer) => { errorCode: number },
  ): Promise<number> {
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
    // Tells admin API instances to push a refresh to dashboards (PLAN.md, "Redis keys").
    this.options.coordination.publish?.({ type: 'metadata', controllerEpoch: this.epoch });
    return new Map(ids.map((id, i) => [id, codes[i] as number]));
  }

  /** Full sync after winning the lease: elect leaders, every live broker's partitions, then metadata. */
  private async syncAll(): Promise<void> {
    await this.guard('sync');
    await this.electLeaders();
    this.dispatch([...this.live].map((id) => [id, this.partitionsOf(id)]));
  }

  /** Sends LeaderAndIsr per broker, then UpdateMetadata, without waiting (a frozen broker must not stall us). */
  private dispatch(targets: Array<[number, PartitionRow[]]>): void {
    for (const [id, rows] of targets) {
      if (rows.length > 0) void this.sendLeaderAndIsr(id, rows);
    }
    void this.pushMetadata().catch((err: unknown) => this.log.warn({ err }, 'metadata push failed'));
  }

  /**
   * Recomputes leaders and ISRs against the live brokers: dead brokers leave every ISR, a partition whose
   * leader died gets the first live in-sync replica (preferred order), and an offline partition comes back
   * once one of its last in-sync replicas returns. Writes all changes under the epoch fence.
   */
  private async electLeaders(): Promise<PartitionRow[]> {
    const changed: Array<{ row: PartitionRow; expected: number }> = [];
    for (const row of this.partitions.values()) {
      const next = this.electFor(row);
      if (next) changed.push({ row: next, expected: row.partitionEpoch });
    }
    if (changed.length === 0) return [];
    try {
      await this.store.withControllerEpoch(this.epoch, async (client) => {
        for (const c of changed) {
          if (!(await this.store.updatePartition(client, c.row, c.expected))) {
            throw new Error(
              `Partition epoch of ${c.row.topic}-${c.row.partition} moved underneath the controller`,
            );
          }
        }
      });
    } catch (err) {
      if (err instanceof StaleControllerEpochError) {
        this.log.warn(
          { ownEpoch: err.ownEpoch, currentEpoch: err.currentEpoch },
          'PostgreSQL rejected a write from a stale controller epoch',
        );
        this.resign(err.message);
        throw new NotControllerError();
      }
      throw err;
    }
    for (const c of changed) {
      this.partitions.set(partitionKey(c.row.topic, c.row.partition), c.row);
      this.log.info(
        {
          topic: c.row.topic,
          partition: c.row.partition,
          leader: c.row.leader,
          leaderEpoch: c.row.leaderEpoch,
          isr: c.row.isr,
        },
        c.row.leader < 0
          ? 'partition offline: no live in-sync replica'
          : 'partition leadership or ISR changed',
      );
    }
    return changed.map((c) => c.row);
  }

  private electFor(row: PartitionRow): PartitionRow | undefined {
    const liveIsr = row.isr.filter((id) => this.live.has(id));
    const leaderAlive = row.leader >= 0 && this.live.has(row.leader);
    if (leaderAlive) {
      if (liveIsr.length === row.isr.length) return undefined;
      return { ...row, isr: liveIsr, partitionEpoch: row.partitionEpoch + 1 };
    }
    const next = (leader: number, isr: number[]): PartitionRow => ({
      ...row,
      leader,
      leaderEpoch: row.leaderEpoch + 1,
      isr,
      partitionEpoch: row.partitionEpoch + 1,
    });
    const candidate = row.replicas.find((id) => liveIsr.includes(id));
    if (candidate !== undefined) return next(candidate, liveIsr);
    const unclean = this.topics.get(row.topic)?.config['unclean.leader.election.enable'] === true;
    const anyLive = row.replicas.find((id) => this.live.has(id));
    if (unclean && anyLive !== undefined) return next(anyLive, [anyLive]);
    // Offline. Keep the last ISR so one of those replicas can lead again when it returns.
    if (row.leader < 0) return undefined;
    return next(-1, row.isr);
  }

  private async checkLiveness(): Promise<void> {
    if (!this.active) return;
    if (!this.lease.isHeld()) {
      this.resign('lease expired');
      return;
    }
    const { brokers, live: beats } = await this.options.coordination.membership.snapshot();
    if (!this.active) return;
    this.brokers = new Map(brokers.map((b) => [b.brokerId, b]));
    const heartbeats = new Map([...beats].filter(([id]) => this.brokers.has(id)));
    const nowLive = new Set(heartbeats.keys());
    // A broker that restarted within one heartbeat TTL never looked dead, but it lost its state: handle it
    // as a failure followed by a startup, as Kafka does with broker epochs.
    const bounced = [...nowLive].filter(
      (id) => this.live.has(id) && this.incarnations.get(id) !== heartbeats.get(id),
    );
    const joined = [...[...nowLive].filter((id) => !this.live.has(id)), ...bounced];
    const left = [...this.live].filter((id) => !nowLive.has(id));
    const resync = [...this.resync].filter((id) => nowLive.has(id) && !joined.includes(id));
    if (joined.length === 0 && left.length === 0 && resync.length === 0) return;
    await this.guard('liveness');
    if (joined.length > 0 || left.length > 0)
      this.log.info({ joined, left, bounced, live: [...nowLive] }, 'broker liveness changed');
    const changedRows = new Map<string, PartitionRow>();
    if (bounced.length > 0) {
      this.live = new Set([...nowLive].filter((id) => !bounced.includes(id)));
      for (const row of await this.electLeaders())
        changedRows.set(partitionKey(row.topic, row.partition), row);
    }
    this.live = nowLive;
    this.incarnations = heartbeats;
    for (const row of await this.electLeaders()) changedRows.set(partitionKey(row.topic, row.partition), row);
    const changed = [...changedRows.values()].map(
      (row) => this.partitions.get(partitionKey(row.topic, row.partition)) ?? row,
    );
    const targets = new Map<number, Map<string, PartitionRow>>();
    const add = (id: number, row: PartitionRow): void => {
      if (!this.live.has(id)) return;
      const m = targets.get(id) ?? new Map<string, PartitionRow>();
      m.set(partitionKey(row.topic, row.partition), row);
      targets.set(id, m);
    };
    for (const id of [...joined, ...resync]) for (const row of this.partitionsOf(id)) add(id, row);
    for (const row of changed) for (const id of row.replicas) add(id, row);
    this.dispatch([...targets].map(([id, m]) => [id, [...m.values()]]));
  }

  /**
   * AlterPartition: a leader proposes a new ISR. It is written only if the proposer still leads at the same
   * leader epoch and its partition epoch is current, so proposals built on stale state are rejected.
   */
  alterPartition(req: {
    brokerId: number;
    topic: string;
    partition: number;
    leaderEpoch: number;
    partitionEpoch: number;
    newIsr: number[];
  }): Promise<AlterPartitionResponse> {
    return this.queue.run(async () => {
      const reply = (
        errorCode: number,
        row?: PartitionRow,
        errorMessage: string | null = null,
      ): AlterPartitionResponse => ({
        errorCode,
        errorMessage,
        leader: row?.leader ?? -1,
        leaderEpoch: row?.leaderEpoch ?? -1,
        isr: row?.isr ?? [],
        partitionEpoch: row?.partitionEpoch ?? -1,
      });
      try {
        await this.guard('alterPartition');
      } catch {
        return reply(ErrorCode.NOT_CONTROLLER);
      }
      const row = this.partitions.get(partitionKey(req.topic, req.partition));
      if (!row) return reply(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
      if (row.leader !== req.brokerId || row.leaderEpoch !== req.leaderEpoch) {
        return reply(ErrorCode.FENCED_LEADER_EPOCH, row);
      }
      if (row.partitionEpoch !== req.partitionEpoch) {
        return reply(
          ErrorCode.INVALID_REQUEST,
          row,
          `stale partition epoch ${req.partitionEpoch}; current is ${row.partitionEpoch}`,
        );
      }
      const isr = req.newIsr;
      const added = isr.filter((id) => !row.isr.includes(id));
      const invalid =
        isr.length === 0 ||
        !isr.includes(row.leader) ||
        new Set(isr).size !== isr.length ||
        isr.some((id) => !row.replicas.includes(id)) ||
        added.some((id) => !this.live.has(id));
      if (invalid) return reply(ErrorCode.INVALID_REQUEST, row, `invalid ISR ${isr.join(',')}`);
      const next: PartitionRow = { ...row, isr: [...isr], partitionEpoch: row.partitionEpoch + 1 };
      try {
        await this.store.withControllerEpoch(this.epoch, async (client) => {
          if (!(await this.store.updatePartition(client, next, row.partitionEpoch))) {
            throw new Error(
              `Partition epoch of ${row.topic}-${row.partition} moved underneath the controller`,
            );
          }
        });
      } catch (err) {
        if (err instanceof StaleControllerEpochError) {
          this.log.warn(
            { ownEpoch: err.ownEpoch, currentEpoch: err.currentEpoch },
            'PostgreSQL rejected a write from a stale controller epoch',
          );
          this.resign(err.message);
          return reply(ErrorCode.NOT_CONTROLLER);
        }
        throw err;
      }
      this.partitions.set(partitionKey(row.topic, row.partition), next);
      this.log.info(
        {
          topic: row.topic,
          partition: row.partition,
          from: row.isr,
          to: next.isr,
          partitionEpoch: next.partitionEpoch,
        },
        added.length > 0 ? 'ISR expanded' : 'ISR shrank',
      );
      void this.pushMetadata().catch((err: unknown) => this.log.warn({ err }, 'metadata push failed'));
      return reply(ErrorCode.NONE, next);
    });
  }

  /** InitProducerId: a fresh producer id at epoch 0 for an idempotent producer. */
  async initProducerId(): Promise<InitProducerIdResponse> {
    if (!this.isActive) return { errorCode: ErrorCode.NOT_CONTROLLER, producerId: -1, producerEpoch: -1 };
    let producerId: number;
    try {
      producerId = await this.store.nextProducerId();
    } catch (err) {
      if (err instanceof StaleControllerEpochError) {
        this.resign(err.message);
        return { errorCode: ErrorCode.NOT_CONTROLLER, producerId: -1, producerEpoch: -1 };
      }
      throw err;
    }
    this.log.debug({ producerId }, 'assigned producer id');
    return { errorCode: ErrorCode.NONE, producerId, producerEpoch: 0 };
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
      await this.store.withControllerEpoch(this.epoch, (client) =>
        this.store.insertTopic(client, topic, rows),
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
          await this.store.withControllerEpoch(this.epoch, (client) => this.store.deleteTopic(client, name));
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
    this.groupCoordinator?.stop();
    this.groupCoordinator = undefined;
    if (wasActive) await this.lease.release().catch(() => undefined);
  }

  /** The group coordinator, present only while this broker is the active controller. */
  get coordinator(): GroupCoordinator | undefined {
    return this.isActive ? this.groupCoordinator : undefined;
  }

  /** Abrupt stop for crash tests: timers die, the lease is left to expire on its own. */
  crash(): void {
    this.stopped = true;
    this.active = false;
    for (const t of [this.electionTimer, this.renewTimer, this.livenessTimer]) {
      if (t) clearTimeout(t);
    }
    this.groupCoordinator?.stop();
    this.groupCoordinator = undefined;
    this.lease.forget();
  }
}

export class NotControllerError extends Error {
  constructor() {
    super('This broker is not the controller');
    this.name = 'NotControllerError';
  }
}
