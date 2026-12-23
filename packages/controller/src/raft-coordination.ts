import { performance } from 'node:perf_hooks';
import type { z } from 'zod';
import type { Logger } from '@tributary/common';
import {
  ApiKey,
  decodeJson,
  encodeJson,
  ErrorCode,
  raftAppendResponseSchema,
  raftInstallSnapshotResponseSchema,
  raftVoteResponseSchema,
  type BrokerHeartbeatResponse,
  type BrokerInfo,
} from '@tributary/protocol';
import type {
  ClusterMembership,
  ControllerCoordination,
  ControllerElection,
  ControllerStore,
} from './coordination.js';
import { TopicAlreadyExistsError, type BrokerTransport } from './controller.js';
import {
  MetadataImage,
  type ApplyResult,
  type MetadataCommand,
  type MetadataOp,
  type MetadataSnapshot,
  type OffsetRecord,
} from './metadata-image.js';
import {
  StaleControllerEpochError,
  type ClusterState,
  type PartitionRow,
  type TopicRow,
} from './metadata-store.js';
import {
  NotLeaderError,
  RaftNode,
  StaleTermError,
  type AppendEntriesRequest,
  type AppendEntriesResponse,
  type InstallSnapshotRequest,
  type InstallSnapshotResponse,
  type RaftStorage,
  type RequestVoteRequest,
  type RequestVoteResponse,
} from './raft.js';

export interface RaftQuorumTimings {
  /** Raft election timeout range. Defaults 1 000 to 2 000 ms. */
  electionMinMs: number;
  electionMaxMs: number;
  /** Leader heartbeat (empty AppendEntries) interval. Default 200 ms. */
  heartbeatMs: number;
  /** Applied entries kept before the log is compacted into a snapshot. Default 1 000. */
  snapshotThreshold: number;
  /** How long a proposal may take to commit. Default 5 000 ms. */
  proposeTimeoutMs: number;
  /** Timeout of one Raft RPC to a peer. Default 1 000 ms. */
  rpcTimeoutMs: number;
}

export const DEFAULT_RAFT_QUORUM_TIMINGS: RaftQuorumTimings = {
  electionMinMs: 1_000,
  electionMaxMs: 2_000,
  heartbeatMs: 200,
  snapshotThreshold: 1_000,
  proposeTimeoutMs: 5_000,
  rpcTimeoutMs: 1_000,
};

export interface RaftCoordinationOptions {
  brokerId: number;
  /** Every voter of the controller quorum, with the address of its broker port. */
  voters: readonly BrokerInfo[];
  transport: BrokerTransport;
  storage?: RaftStorage;
  logger: Logger;
  timings?: Partial<RaftQuorumTimings>;
  /** A broker that has not sent a heartbeat for this long is dead. */
  sessionTimeoutMs: number;
  random?: () => number;
}

interface Session {
  incarnation: string;
  host: string;
  port: number;
  seenAt: number;
}

interface Tx {
  ops: MetadataOp[];
  commands: MetadataCommand[];
}

/**
 * Coordination through an embedded Raft controller quorum (Phase 9, ADR 0006), with no PostgreSQL or
 * Redis. The voters replicate every metadata change, committed offset, group generation and producer-id
 * allocation as a command in one Raft log, and each applies the committed commands to its MetadataImage.
 * The quorum leader is the controller: its controller epoch is its Raft term, it starts by committing a
 * LeaderChange entry (so its image holds everything earlier terms committed), and it stops acting the
 * moment it loses leadership or contact with a majority. Brokers send heartbeats to every voter, so a new
 * leader already knows which brokers are alive.
 */
export class RaftCoordination implements ControllerCoordination {
  readonly mode = 'raft' as const;
  readonly image = new MetadataImage();
  /** Present only on voters. */
  readonly node: RaftNode | undefined;
  readonly store: ControllerStore;
  readonly election: ControllerElection;
  readonly membership: ClusterMembership;
  private readonly timings: RaftQuorumTimings;
  private readonly sessions = new Map<number, Session>();
  private readonly voters: Map<string, BrokerInfo>;
  private epoch = -1;

  /** Test-only fault injection: while `isolated`, this voter neither sends nor accepts Raft RPCs. */
  readonly testHooks: { isolated?: boolean } = {};

  constructor(private readonly options: RaftCoordinationOptions) {
    this.timings = { ...DEFAULT_RAFT_QUORUM_TIMINGS, ...options.timings };
    this.voters = new Map(options.voters.map((v) => [String(v.brokerId), v]));
    const id = String(options.brokerId);
    if (this.voters.has(id)) {
      this.node = new RaftNode({
        id,
        peers: [...this.voters.keys()].filter((p) => p !== id),
        storage: options.storage,
        electionMinMs: this.timings.electionMinMs,
        electionMaxMs: this.timings.electionMaxMs,
        heartbeatMs: this.timings.heartbeatMs,
        snapshotThreshold: this.timings.snapshotThreshold,
        random: options.random,
        transport: {
          requestVote: (peer, req) => this.rpc(peer, ApiKey.RaftVote, req, raftVoteResponseSchema),
          appendEntries: (peer, req) => this.rpc(peer, ApiKey.RaftAppend, req, raftAppendResponseSchema),
          installSnapshot: (peer, req) =>
            this.rpc(peer, ApiKey.RaftInstallSnapshot, req, raftInstallSnapshotResponseSchema),
        },
        apply: (entry) => this.image.apply(entry.command as MetadataCommand),
        takeSnapshot: () => this.image.snapshot(),
        restoreSnapshot: (data) => this.image.restore(data as MetadataSnapshot | undefined),
        onStateChange: (state, term, leaderId) =>
          options.logger.info({ state, term, leaderId }, 'controller quorum state changed'),
      });
    }
    this.store = this.createStore();
    this.election = this.createElection();
    this.membership = { snapshot: () => this.membershipSnapshot() };
  }

  get isVoter(): boolean {
    return this.node !== undefined;
  }

  /** The quorum leader's broker id as this voter knows it, or -1. */
  get leaderId(): number {
    const leader = this.node?.leaderId;
    return leader === undefined ? -1 : Number(leader);
  }

  async start(): Promise<void> {
    await this.node?.start();
  }

  stop(): void {
    this.node?.stop();
  }

  private async rpc<S extends z.ZodType<{ errorCode: number }>>(
    peer: string,
    apiKey: number,
    body: unknown,
    schema: S,
  ): Promise<z.output<S>> {
    const broker = this.voters.get(peer);
    if (!broker) throw new Error(`Unknown controller voter ${peer}`);
    if (this.testHooks.isolated) throw new Error('isolated by a test');
    const res = decodeJson(
      schema,
      await this.options.transport.send(broker, apiKey, encodeJson(body), this.timings.rpcTimeoutMs),
      'controller quorum response',
    );
    if (res.errorCode !== ErrorCode.NONE) throw new Error(`Voter ${peer} answered error ${res.errorCode}`);
    return res;
  }

  // Raft RPCs from other voters, routed here by the broker's request handler.

  private reachable(): RaftNode {
    if (!this.node) throw new Error('This broker is not a controller voter');
    if (this.testHooks.isolated) throw new Error('isolated by a test');
    return this.node;
  }

  requestVote(req: RequestVoteRequest): Promise<RequestVoteResponse> {
    return this.reachable().requestVote(req);
  }

  appendEntries(req: AppendEntriesRequest): Promise<AppendEntriesResponse> {
    return this.reachable().appendEntries(req);
  }

  installSnapshot(req: InstallSnapshotRequest): Promise<InstallSnapshotResponse> {
    return this.reachable().installSnapshot(req);
  }

  /** A broker's heartbeat: every voter records it, so whichever becomes leader knows who is alive. */
  recordHeartbeat(req: {
    brokerId: number;
    host: string;
    port: number;
    incarnation: string;
    leaving?: boolean;
  }): BrokerHeartbeatResponse {
    if (!this.node) return { errorCode: ErrorCode.NOT_CONTROLLER, controllerId: -1 };
    if (req.leaving) {
      if (this.sessions.get(req.brokerId)?.incarnation === req.incarnation)
        this.sessions.delete(req.brokerId);
    } else {
      this.sessions.set(req.brokerId, {
        incarnation: req.incarnation,
        host: req.host,
        port: req.port,
        seenAt: performance.now(),
      });
    }
    return { errorCode: ErrorCode.NONE, controllerId: this.leaderId };
  }

  private liveSessions(): Map<number, Session> {
    const now = performance.now();
    return new Map([...this.sessions].filter(([, s]) => now - s.seenAt < this.options.sessionTimeoutMs));
  }

  /** Registers (through the log) every live broker whose address the image lacks, then reports. */
  private async membershipSnapshot(): Promise<{ brokers: BrokerInfo[]; live: Map<number, string> }> {
    const live = this.liveSessions();
    for (const [brokerId, s] of live) {
      const known = this.image.brokers.get(brokerId);
      if (known && known.host === s.host && known.port === s.port) continue;
      await this.propose({ type: 'RegisterBroker', broker: { brokerId, host: s.host, port: s.port } });
    }
    return {
      brokers: this.image.brokerList(),
      live: new Map([...live].map(([id, s]) => [id, s.incarnation])),
    };
  }

  /** Proposes a command as the current leader and returns its apply result; leadership loss is a stale epoch. */
  private async propose(command: MetadataCommand, expectedEpoch?: number): Promise<ApplyResult> {
    const node = this.node;
    if (!node) throw new StaleControllerEpochError(expectedEpoch ?? -1, -1);
    try {
      const { result } = await node.propose(command, {
        expectedTerm: expectedEpoch,
        timeoutMs: this.timings.proposeTimeoutMs,
      });
      return result as ApplyResult;
    } catch (err) {
      if (err instanceof NotLeaderError || err instanceof StaleTermError) {
        throw new StaleControllerEpochError(expectedEpoch ?? node.currentTerm, node.currentTerm);
      }
      throw err;
    }
  }

  private check(result: ApplyResult, epoch: number): void {
    if (result.ok) return;
    if (result.reason === 'staleEpoch') throw new StaleControllerEpochError(epoch, result.currentEpoch ?? -1);
    if (result.reason === 'topicExists') throw new TopicAlreadyExistsError(result.message);
    throw new Error(result.message);
  }

  private leadsIn(epoch: number): boolean {
    const node = this.node;
    return !!node && node.state === 'leader' && node.currentTerm === epoch && node.hasQuorumContact();
  }

  private createElection(): ControllerElection {
    return {
      renewIntervalMs: this.timings.heartbeatMs,
      tryAcquire: async () => {
        const node = this.node;
        if (!node || node.state !== 'leader' || !node.hasQuorumContact()) return undefined;
        const term = node.currentTerm;
        try {
          // Committing an entry of its own term proves leadership and applies everything before it.
          const result = await this.propose(
            { type: 'LeaderChange', controllerEpoch: term, controllerId: this.options.brokerId },
            term,
          );
          if (!result.ok) return undefined;
        } catch (err) {
          this.options.logger.debug({ err }, 'controller quorum leader could not commit its first entry');
          return undefined;
        }
        this.epoch = term;
        return term;
      },
      retryDelayMs: async () => Math.max(50, Math.floor(this.timings.heartbeatMs / 2)),
      renew: async () => this.leadsIn(this.epoch),
      isHeld: () => this.leadsIn(this.epoch),
      release: async () => undefined,
      forget: () => {
        this.epoch = -1;
      },
    };
  }

  private createStore(): ControllerStore {
    const fenced = (epoch: number): void => {
      if (!this.leadsIn(epoch)) {
        throw new StaleControllerEpochError(epoch, this.node?.currentTerm ?? -1);
      }
    };
    const tx = (t: unknown): Tx => t as Tx;
    return {
      loadState: async (): Promise<ClusterState> => this.image.clusterState(),
      withControllerEpoch: async <T>(epoch: number, fn: (t: unknown) => Promise<T>): Promise<T> => {
        fenced(epoch);
        const t: Tx = { ops: [], commands: [] };
        const value = await fn(t);
        if (t.ops.length > 0) {
          this.check(await this.propose({ type: 'Batch', controllerEpoch: epoch, ops: t.ops }, epoch), epoch);
        }
        for (const command of t.commands) this.check(await this.propose(command, epoch), epoch);
        return value;
      },
      insertTopic: async (t: unknown, topic: TopicRow, partitions: PartitionRow[]) => {
        tx(t).ops.push({ op: 'CreateTopic', topic, partitions });
      },
      deleteTopic: async (t: unknown, name: string) => {
        tx(t).ops.push({ op: 'DeleteTopic', name });
        return true;
      },
      updatePartition: async (t: unknown, row: PartitionRow, expectedEpoch: number) => {
        // Checked when the batch applies: a moved partition epoch fails the whole batch.
        tx(t).ops.push({ op: 'UpdatePartition', row, expectedEpoch });
        return true;
      },
      commitOffsets: async (t: unknown, groupId: string, offsets: readonly OffsetRecord[]) => {
        const epoch = this.epoch;
        tx(t).commands.push({
          type: 'CommitOffsets',
          controllerEpoch: epoch,
          groupId,
          offsets: [...offsets],
        });
      },
      fetchOffsets: async (groupId, partitions) => this.image.fetchOffsets(groupId, partitions),
      listGroups: async () => this.image.groupIds(),
      nextProducerId: async () => {
        const epoch = this.epoch;
        fenced(epoch);
        const result = await this.propose(
          { type: 'AllocateProducerIds', controllerEpoch: epoch, count: 1 },
          epoch,
        );
        this.check(result, epoch);
        return (result as { value: number }).value;
      },
      groupGeneration: (groupId) => this.image.generations.get(groupId),
      recordGroupGeneration: async (epoch, groupId, generation) => {
        fenced(epoch);
        this.check(
          await this.propose({ type: 'GroupGeneration', controllerEpoch: epoch, groupId, generation }, epoch),
          epoch,
        );
      },
    };
  }
}
