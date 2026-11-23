import { delay, type Logger } from '@tributary/common';
import {
  ApiKey,
  decodeJson,
  encodeJson,
  ErrorCode,
  findCoordinatorResponseSchema,
  heartbeatResponseSchema,
  joinGroupResponseSchema,
  leaveGroupResponseSchema,
  offsetCommitResponseSchema,
  offsetFetchResponseSchema,
  ProtocolError,
  type BrokerInfo,
} from '@tributary/protocol';
import type { z } from 'zod';
import type { ClusterClient } from './cluster.js';

export interface GroupOptions {
  groupId: string;
  /** session.timeout.ms, default 10 000. */
  sessionTimeoutMs?: number;
  /** heartbeat.interval.ms, default 3 000. */
  heartbeatIntervalMs?: number;
  /** rebalance.timeout.ms, default 30 000. */
  rebalanceTimeoutMs?: number;
  /** Server-side assignor, default range. */
  assignor?: 'range' | 'roundrobin';
  /** Commit positions every autoCommitIntervalMs (default true). */
  autoCommit?: boolean;
  /** auto.commit.interval.ms, default 5 000. */
  autoCommitIntervalMs?: number;
}

export interface TopicPartitionOffset {
  topic: string;
  partition: number;
  offset: number;
}

/** Asks any broker which broker coordinates `groupId` (the active controller). */
export async function findCoordinator(cluster: ClusterClient, groupId: string): Promise<BrokerInfo> {
  let lastError: unknown;
  for (let attempt = 0; attempt < 20; attempt++) {
    try {
      const conn = await cluster.anyConnection();
      const res = decodeJson(
        findCoordinatorResponseSchema,
        await conn.request(ApiKey.FindCoordinator, encodeJson({ groupId }), { timeoutMs: 5_000 }),
        'FindCoordinator response',
      );
      if (res.errorCode === ErrorCode.NONE && res.coordinator) return res.coordinator;
      lastError = new ProtocolError(res.errorCode as ErrorCode, `FindCoordinator ${groupId}`);
    } catch (err) {
      lastError = err;
    }
    await cluster.refreshMetadata().catch(() => undefined);
    await delay(Math.min(100 * (attempt + 1), 1_000));
  }
  throw lastError;
}

/**
 * One consumer's membership in a group: joins (the coordinator assigns partitions on the server), sends
 * heartbeats in the background, notices rebalances, and commits with its member id and generation.
 */
export class GroupMembership {
  memberId = '';
  generation = -1;
  /** Set when the consumer must rejoin before its next fetch (start, rebalance, fenced). */
  needsRejoin = true;
  private coordinator: BrokerInfo | undefined;
  private heartbeatTimer: NodeJS.Timeout | undefined;
  /**
   * The heartbeat in flight, if any. Only one is sent at a time, and stopHeartbeats() disowns it, so an
   * answer that arrives after a join or leave cannot undo the newer membership.
   */
  private heartbeatInFlight: symbol | undefined;
  readonly sessionTimeoutMs: number;
  readonly heartbeatIntervalMs: number;
  readonly rebalanceTimeoutMs: number;

  constructor(
    private readonly cluster: ClusterClient,
    readonly topics: string[],
    readonly options: GroupOptions,
    private readonly logger: Logger,
  ) {
    this.sessionTimeoutMs = options.sessionTimeoutMs ?? 10_000;
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? 3_000;
    this.rebalanceTimeoutMs = options.rebalanceTimeoutMs ?? 30_000;
  }

  private async coordinatorInfo(): Promise<BrokerInfo> {
    this.coordinator ??= await findCoordinator(this.cluster, this.options.groupId);
    return this.coordinator;
  }

  /** Forgets the coordinator after it moved or stopped answering (unless a newer one was found already). */
  private lostCoordinator(which: BrokerInfo | undefined = this.coordinator): void {
    if (this.coordinator === which) this.coordinator = undefined;
  }

  /**
   * Sends a group request to the coordinator and decodes the answer. The coordinator is forgotten when it
   * cannot be reached or says NOT_COORDINATOR, so the next request looks it up again.
   */
  private async request<S extends z.ZodType<{ errorCode: number }>>(
    apiKey: number,
    body: unknown,
    schema: S,
    timeoutMs: number,
  ): Promise<z.output<S>> {
    const coordinator = await this.coordinatorInfo();
    try {
      const conn = await this.cluster.connectionToAddress(coordinator.host, coordinator.port);
      const res = decodeJson(
        schema,
        await conn.request(apiKey, encodeJson(body), { timeoutMs }),
        'group response',
      );
      if (res.errorCode === ErrorCode.NOT_COORDINATOR) this.lostCoordinator(coordinator);
      return res;
    } catch (err) {
      this.lostCoordinator(coordinator);
      throw err;
    }
  }

  /** Joins (or rejoins) and returns this member's partitions once the rebalance completes. */
  async join(): Promise<{ topic: string; partition: number }[]> {
    this.stopHeartbeats();
    for (let attempt = 0; ; attempt++) {
      try {
        const res = await this.request(
          ApiKey.JoinGroup,
          {
            groupId: this.options.groupId,
            memberId: this.memberId,
            clientId: this.cluster.clientId,
            sessionTimeoutMs: this.sessionTimeoutMs,
            rebalanceTimeoutMs: this.rebalanceTimeoutMs,
            topics: this.topics,
            assignor: this.options.assignor ?? 'range',
          },
          joinGroupResponseSchema,
          this.rebalanceTimeoutMs + 10_000,
        );
        if (res.errorCode === ErrorCode.NONE) {
          this.memberId = res.memberId;
          this.generation = res.generation;
          this.needsRejoin = false;
          this.startHeartbeats();
          this.logger.debug({ groupId: this.options.groupId, generation: res.generation }, 'joined group');
          return res.assignment.flatMap((a) =>
            a.partitions.map((partition) => ({ topic: a.topic, partition })),
          );
        }
        if (res.errorCode === ErrorCode.UNKNOWN_MEMBER_ID) this.memberId = '';
        else if (
          res.errorCode !== ErrorCode.NOT_COORDINATOR &&
          res.errorCode !== ErrorCode.REBALANCE_IN_PROGRESS
        ) {
          throw new ProtocolError(res.errorCode as ErrorCode, `JoinGroup ${this.options.groupId}`);
        }
      } catch (err) {
        if (err instanceof ProtocolError && !err.retriable && err.code !== ErrorCode.REQUEST_TIMED_OUT)
          throw err;
        if (attempt > 30) throw err;
      }
      await delay(Math.min(100 * (attempt + 1), 1_000));
    }
  }

  private startHeartbeats(): void {
    this.stopHeartbeats();
    this.heartbeatTimer = setInterval(() => void this.heartbeat(), this.heartbeatIntervalMs);
    this.heartbeatTimer.unref();
  }

  stopHeartbeats(): void {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = undefined;
    this.heartbeatInFlight = undefined;
  }

  private async heartbeat(): Promise<void> {
    if (this.heartbeatInFlight) return;
    const token = Symbol('heartbeat');
    this.heartbeatInFlight = token;
    try {
      const res = await this.request(
        ApiKey.Heartbeat,
        { groupId: this.options.groupId, memberId: this.memberId, generation: this.generation },
        heartbeatResponseSchema,
        this.heartbeatIntervalMs + 5_000,
      );
      // A join or leave since this was sent makes the answer about a membership we no longer hold.
      if (this.heartbeatInFlight !== token) return;
      switch (res.errorCode) {
        case ErrorCode.NONE:
          return;
        case ErrorCode.REBALANCE_IN_PROGRESS:
        case ErrorCode.ILLEGAL_GENERATION:
          this.needsRejoin = true;
          return;
        case ErrorCode.UNKNOWN_MEMBER_ID:
          this.memberId = '';
          this.needsRejoin = true;
          return;
        default:
          this.lostCoordinator();
          this.needsRejoin = true;
      }
    } catch {
      // request() forgot the coordinator; the next heartbeat looks it up again.
    } finally {
      if (this.heartbeatInFlight === token) this.heartbeatInFlight = undefined;
    }
  }

  /** Commits positions under this member's generation. Throws ProtocolError (e.g. ILLEGAL_GENERATION). */
  async commit(offsets: TopicPartitionOffset[], generation = this.generation): Promise<void> {
    if (offsets.length === 0) return;
    const res = await this.request(
      ApiKey.OffsetCommit,
      {
        groupId: this.options.groupId,
        memberId: this.memberId,
        generation,
        offsets: offsets.map((o) => ({ ...o, metadata: null })),
      },
      offsetCommitResponseSchema,
      10_000,
    );
    if (res.errorCode !== ErrorCode.NONE) {
      if (res.errorCode === ErrorCode.ILLEGAL_GENERATION || res.errorCode === ErrorCode.UNKNOWN_MEMBER_ID) {
        this.needsRejoin = true;
      }
      throw new ProtocolError(res.errorCode as ErrorCode, `OffsetCommit ${this.options.groupId}`);
    }
  }

  /** Committed offsets for these partitions (−1 where nothing is committed). */
  async committed(partitions: { topic: string; partition: number }[]): Promise<TopicPartitionOffset[]> {
    const res = await this.request(
      ApiKey.OffsetFetch,
      { groupId: this.options.groupId, partitions },
      offsetFetchResponseSchema,
      10_000,
    );
    if (res.errorCode !== ErrorCode.NONE) {
      throw new ProtocolError(res.errorCode as ErrorCode, `OffsetFetch ${this.options.groupId}`);
    }
    return res.offsets.map((o) => ({ topic: o.topic, partition: o.partition, offset: o.offset }));
  }

  /** Leaves the group so its partitions move to the others at once. */
  async leave(): Promise<void> {
    this.stopHeartbeats();
    if (this.memberId === '') return;
    try {
      await this.request(
        ApiKey.LeaveGroup,
        { groupId: this.options.groupId, memberId: this.memberId },
        leaveGroupResponseSchema,
        5_000,
      );
    } catch {
      // The session timeout cleans up after us.
    }
    this.memberId = '';
    this.generation = -1;
  }
}
