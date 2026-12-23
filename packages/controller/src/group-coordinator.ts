import { randomUUID } from 'node:crypto';
import type { Logger } from '@tributary/common';
import {
  ErrorCode,
  type DescribeGroupsResponse,
  type GroupAssignment,
  type HeartbeatResponse,
  type JoinGroupResponse,
  type LeaveGroupResponse,
  type OffsetCommitResponse,
  type OffsetFetchResponse,
} from '@tributary/protocol';
import { assignPartitions, type AssignorName } from './assignors.js';
import type { ControllerStore } from './coordination.js';
import { StaleControllerEpochError } from './metadata-store.js';

export interface GroupCoordinatorOptions {
  store: ControllerStore;
  logger: Logger;
  /** Partition count of a topic, from the controller's metadata. */
  partitionCount: (topic: string) => number | undefined;
  /** The controller epoch that fences offset writes. */
  controllerEpoch: () => number;
  /** How long a group that just became non-empty waits for more members before its first assignment. */
  initialRebalanceDelayMs?: number;
  /** How often to look for members whose session expired. */
  sessionCheckMs?: number;
  now?: () => number;
}

type GroupState = 'Empty' | 'PreparingRebalance' | 'Stable';

interface Member {
  memberId: string;
  clientId: string;
  topics: string[];
  assignor: AssignorName;
  sessionTimeoutMs: number;
  rebalanceTimeoutMs: number;
  lastHeartbeat: number;
  /** Set while the member waits in JoinGroup for the rebalance to finish. */
  pending?: (res: JoinGroupResponse) => void;
  assignment: GroupAssignment;
}

interface Group {
  groupId: string;
  generation: number;
  state: GroupState;
  members: Map<string, Member>;
  rebalanceTimer?: NodeJS.Timeout;
  earliestCompletion: number;
  delayTimer?: NodeJS.Timeout;
}

export interface GroupDescription {
  groupId: string;
  state: GroupState;
  generation: number;
  members: { memberId: string; clientId: string; assignment: GroupAssignment }[];
}

const joinError = (errorCode: number): JoinGroupResponse => ({
  errorCode,
  generation: -1,
  memberId: '',
  members: [],
  assignment: [],
});

/**
 * The group coordinator (docs/PLAN.md, "Consumer groups"), run by the active controller. Rebalances are
 * eager and assigned on the server: JoinGroup waits until every known member has rejoined (or the rebalance
 * timeout drops the stragglers), then the generation bumps and every member gets its partitions in the
 * JoinGroup answer. Heartbeats and commits carry the generation, so zombies are rejected.
 */
export class GroupCoordinator {
  private readonly groups = new Map<string, Group>();
  private sessionTimer: NodeJS.Timeout | undefined;
  private readonly now: () => number;
  private stopped = false;

  constructor(private readonly options: GroupCoordinatorOptions) {
    this.now = options.now ?? (() => performance.now());
  }

  start(): void {
    this.sessionTimer = setInterval(() => this.expireSessions(), this.options.sessionCheckMs ?? 250);
    this.sessionTimer.unref();
  }

  /** Stops coordinating: waiting members are told to find the new coordinator. */
  stop(): void {
    this.stopped = true;
    if (this.sessionTimer) clearInterval(this.sessionTimer);
    for (const g of this.groups.values()) {
      if (g.rebalanceTimer) clearTimeout(g.rebalanceTimer);
      if (g.delayTimer) clearTimeout(g.delayTimer);
      for (const m of g.members.values()) {
        m.pending?.(joinError(ErrorCode.NOT_COORDINATOR));
        m.pending = undefined;
      }
    }
    this.groups.clear();
  }

  describe(groupId: string): GroupDescription | undefined {
    const g = this.groups.get(groupId);
    if (!g) return undefined;
    return {
      groupId,
      state: g.state,
      generation: g.generation,
      members: [...g.members.values()].map((m) => ({
        memberId: m.memberId,
        clientId: m.clientId,
        assignment: m.assignment,
      })),
    };
  }

  private group(groupId: string): Group {
    let g = this.groups.get(groupId);
    if (!g) {
      // A store that keeps generations (the Raft quorum) lets numbering carry on after a failover.
      const generation = this.options.store.groupGeneration?.(groupId) ?? 0;
      g = { groupId, generation, state: 'Empty', members: new Map(), earliestCompletion: 0 };
      this.groups.set(groupId, g);
    }
    return g;
  }

  joinGroup(req: {
    groupId: string;
    memberId: string;
    clientId: string;
    sessionTimeoutMs: number;
    rebalanceTimeoutMs: number;
    topics: string[];
    assignor: AssignorName;
  }): Promise<JoinGroupResponse> {
    if (this.stopped) return Promise.resolve(joinError(ErrorCode.NOT_COORDINATOR));
    const g = this.group(req.groupId);
    let memberId = req.memberId;
    if (memberId === '') memberId = `${req.clientId}-${randomUUID()}`;
    else if (!g.members.has(memberId)) return Promise.resolve(joinError(ErrorCode.UNKNOWN_MEMBER_ID));
    const existing = g.members.get(memberId);
    existing?.pending?.(joinError(ErrorCode.REBALANCE_IN_PROGRESS));
    return new Promise<JoinGroupResponse>((resolve) => {
      g.members.set(memberId, {
        memberId,
        clientId: req.clientId,
        topics: [...req.topics],
        assignor: req.assignor,
        sessionTimeoutMs: req.sessionTimeoutMs,
        rebalanceTimeoutMs: req.rebalanceTimeoutMs,
        lastHeartbeat: this.now(),
        pending: resolve,
        assignment: existing?.assignment ?? [],
      });
      if (g.state !== 'PreparingRebalance') this.prepareRebalance(g, `member ${memberId} joined`);
      this.maybeComplete(g);
    });
  }

  private prepareRebalance(g: Group, reason: string): void {
    const fromEmpty = g.state === 'Empty';
    g.state = 'PreparingRebalance';
    g.earliestCompletion = fromEmpty ? this.now() + (this.options.initialRebalanceDelayMs ?? 300) : 0;
    const timeout = Math.max(1, ...[...g.members.values()].map((m) => m.rebalanceTimeoutMs));
    if (g.rebalanceTimer) clearTimeout(g.rebalanceTimer);
    g.rebalanceTimer = setTimeout(() => this.complete(g), timeout);
    g.rebalanceTimer.unref();
    this.options.logger.info({ groupId: g.groupId, generation: g.generation, reason }, 'group rebalancing');
  }

  private maybeComplete(g: Group): void {
    if (g.state !== 'PreparingRebalance') return;
    if (![...g.members.values()].every((m) => m.pending)) return;
    const wait = g.earliestCompletion - this.now();
    if (wait > 0) {
      if (!g.delayTimer) {
        g.delayTimer = setTimeout(() => {
          g.delayTimer = undefined;
          this.maybeComplete(g);
        }, wait);
        g.delayTimer.unref();
      }
      return;
    }
    this.complete(g);
  }

  /** Ends the rebalance: members that did not rejoin are dropped, the rest get the next generation. */
  private complete(g: Group): void {
    if (g.state !== 'PreparingRebalance') return;
    if (g.rebalanceTimer) clearTimeout(g.rebalanceTimer);
    if (g.delayTimer) clearTimeout(g.delayTimer);
    g.rebalanceTimer = undefined;
    g.delayTimer = undefined;
    for (const [id, m] of g.members) {
      if (!m.pending) {
        g.members.delete(id);
        this.options.logger.info({ groupId: g.groupId, memberId: id }, 'member did not rejoin in time');
      }
    }
    if (g.members.size === 0) {
      g.state = 'Empty';
      return;
    }
    g.generation += 1;
    this.options.store
      .recordGroupGeneration?.(this.options.controllerEpoch(), g.groupId, g.generation)
      .catch((err: unknown) =>
        this.options.logger.debug({ err, groupId: g.groupId }, 'generation not recorded'),
      );
    const members = [...g.members.values()];
    const assignor =
      members.find((m) => m.assignor === 'roundrobin') && members.every((m) => m.assignor === 'roundrobin')
        ? 'roundrobin'
        : 'range';
    const counts = new Map<string, number>();
    for (const topic of new Set(members.flatMap((m) => m.topics))) {
      const n = this.options.partitionCount(topic);
      if (n !== undefined) counts.set(topic, n);
    }
    const assignment = assignPartitions(assignor, members, counts);
    g.state = 'Stable';
    const ids = members.map((m) => m.memberId).sort();
    const now = this.now();
    for (const m of members) {
      m.assignment = assignment.get(m.memberId) ?? [];
      m.lastHeartbeat = now;
      const resolve = m.pending as (r: JoinGroupResponse) => void;
      m.pending = undefined;
      resolve({
        errorCode: ErrorCode.NONE,
        generation: g.generation,
        memberId: m.memberId,
        members: ids,
        assignment: m.assignment,
      });
    }
    this.options.logger.info(
      { groupId: g.groupId, generation: g.generation, members: ids.length, assignor },
      'group stable',
    );
  }

  private removeMember(g: Group, memberId: string, reason: string): void {
    const m = g.members.get(memberId);
    if (!m) return;
    g.members.delete(memberId);
    m.pending?.(joinError(ErrorCode.UNKNOWN_MEMBER_ID));
    this.options.logger.info({ groupId: g.groupId, memberId, reason }, 'member left the group');
    if (g.members.size === 0) {
      if (g.rebalanceTimer) clearTimeout(g.rebalanceTimer);
      if (g.delayTimer) clearTimeout(g.delayTimer);
      g.state = 'Empty';
      return;
    }
    if (g.state === 'Stable') this.prepareRebalance(g, reason);
    this.maybeComplete(g);
  }

  private expireSessions(): void {
    const now = this.now();
    for (const g of this.groups.values()) {
      for (const m of [...g.members.values()]) {
        if (!m.pending && now - m.lastHeartbeat > m.sessionTimeoutMs) {
          this.removeMember(g, m.memberId, 'session timed out');
        }
      }
    }
  }

  heartbeat(req: { groupId: string; memberId: string; generation: number }): HeartbeatResponse {
    if (this.stopped) return { errorCode: ErrorCode.NOT_COORDINATOR };
    const g = this.groups.get(req.groupId);
    const m = g?.members.get(req.memberId);
    if (!g || !m) return { errorCode: ErrorCode.UNKNOWN_MEMBER_ID };
    if (req.generation !== g.generation) return { errorCode: ErrorCode.ILLEGAL_GENERATION };
    m.lastHeartbeat = this.now();
    if (g.state === 'PreparingRebalance') return { errorCode: ErrorCode.REBALANCE_IN_PROGRESS };
    return { errorCode: ErrorCode.NONE };
  }

  leaveGroup(req: { groupId: string; memberId: string }): LeaveGroupResponse {
    if (this.stopped) return { errorCode: ErrorCode.NOT_COORDINATOR };
    const g = this.groups.get(req.groupId);
    if (!g || !g.members.has(req.memberId)) return { errorCode: ErrorCode.UNKNOWN_MEMBER_ID };
    this.removeMember(g, req.memberId, 'left the group');
    return { errorCode: ErrorCode.NONE };
  }

  /**
   * OffsetCommit: members commit with their member id and generation; a stale generation is rejected so a
   * consumer that stalled through a rebalance cannot overwrite its replacement's progress.
   */
  async commitOffsets(req: {
    groupId: string;
    memberId: string;
    generation: number;
    offsets: { topic: string; partition: number; offset: number; metadata: string | null }[];
  }): Promise<OffsetCommitResponse> {
    if (this.stopped) return { errorCode: ErrorCode.NOT_COORDINATOR, results: [] };
    const g = this.groups.get(req.groupId);
    const reject = (errorCode: number): OffsetCommitResponse => ({
      errorCode,
      results: req.offsets.map((o) => ({ topic: o.topic, partition: o.partition, errorCode })),
    });
    if (req.generation >= 0 || req.memberId !== '') {
      if (!g || !g.members.has(req.memberId)) return reject(ErrorCode.UNKNOWN_MEMBER_ID);
      if (req.generation !== g.generation) return reject(ErrorCode.ILLEGAL_GENERATION);
    } else if (g && g.members.size > 0) {
      // A standalone commit may not interfere with an active group.
      return reject(ErrorCode.UNKNOWN_MEMBER_ID);
    }
    const unknown = req.offsets.filter((o) => {
      const n = this.options.partitionCount(o.topic);
      return n === undefined || o.partition >= n;
    });
    if (unknown.length > 0) return reject(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
    try {
      await this.options.store.withControllerEpoch(this.options.controllerEpoch(), (client) =>
        this.options.store.commitOffsets(client, req.groupId, req.offsets),
      );
    } catch (err) {
      if (err instanceof StaleControllerEpochError) return reject(ErrorCode.NOT_COORDINATOR);
      throw err;
    }
    return {
      errorCode: ErrorCode.NONE,
      results: req.offsets.map((o) => ({
        topic: o.topic,
        partition: o.partition,
        errorCode: ErrorCode.NONE,
      })),
    };
  }

  /**
   * DescribeGroups: every requested group (or every known group) with its state, generation and members.
   * Groups that exist only as committed offsets, for example after a coordinator failover, are Empty.
   */
  async describeGroups(groupIds: string[] | null): Promise<DescribeGroupsResponse> {
    if (this.stopped) return { errorCode: ErrorCode.NOT_COORDINATOR, groups: [] };
    const ids =
      groupIds ?? [...new Set([...this.groups.keys(), ...(await this.options.store.listGroups())])].sort();
    return {
      errorCode: ErrorCode.NONE,
      groups: ids.map(
        (groupId) => this.describe(groupId) ?? { groupId, state: 'Empty', generation: 0, members: [] },
      ),
    };
  }

  async fetchOffsets(req: {
    groupId: string;
    partitions: { topic: string; partition: number }[] | null;
  }): Promise<OffsetFetchResponse> {
    if (this.stopped) return { errorCode: ErrorCode.NOT_COORDINATOR, offsets: [] };
    return {
      errorCode: ErrorCode.NONE,
      offsets: await this.options.store.fetchOffsets(req.groupId, req.partitions),
    };
  }
}
