import { rename, readFile, writeFile } from 'node:fs/promises';
import { performance } from 'node:perf_hooks';
import { SerialQueue } from '@tributary/common';

export interface RaftLogEntry {
  term: number;
  command: unknown;
}

export interface RequestVoteRequest {
  term: number;
  candidateId: string;
  lastLogIndex: number;
  lastLogTerm: number;
  /**
   * A pre-vote (Raft thesis, section 9.6) asks "would you vote for me in `term`?" without changing any
   * state, so a node cut off from the others cannot raise its term and depose a healthy leader on return.
   */
  preVote?: boolean;
}

export interface RequestVoteResponse {
  term: number;
  voteGranted: boolean;
}

export interface AppendEntriesRequest {
  term: number;
  leaderId: string;
  prevLogIndex: number;
  prevLogTerm: number;
  entries: RaftLogEntry[];
  leaderCommit: number;
}

export interface AppendEntriesResponse {
  term: number;
  success: boolean;
  /**
   * On success, the index of the last entry the follower now holds from this request. On a log mismatch,
   * the follower's last log index, which lets the leader skip back further than one entry at a time.
   */
  matchIndex: number;
}

/** Sent instead of AppendEntries when a follower needs entries the leader has already compacted away. */
export interface InstallSnapshotRequest {
  term: number;
  leaderId: string;
  lastIncludedIndex: number;
  lastIncludedTerm: number;
  data: unknown;
}

export interface InstallSnapshotResponse {
  term: number;
  /** The index the follower now holds up to (the snapshot's last index on success). */
  matchIndex: number;
}

export interface RaftTransport {
  requestVote(peer: string, request: RequestVoteRequest): Promise<RequestVoteResponse>;
  appendEntries(peer: string, request: AppendEntriesRequest): Promise<AppendEntriesResponse>;
  /** Needed only when the node takes snapshots. */
  installSnapshot?(peer: string, request: InstallSnapshotRequest): Promise<InstallSnapshotResponse>;
}

export interface RaftSnapshot {
  /** Index and term of the last entry the snapshot covers. */
  index: number;
  term: number;
  data: unknown;
}

/** What a node must keep across restarts (Raft's persistent state): term, vote, snapshot and log. */
export interface RaftHardState {
  currentTerm: number;
  votedFor: string | null;
  /** Entries after the snapshot (all entries when there is none). */
  log: RaftLogEntry[];
  snapshot?: RaftSnapshot;
}

/**
 * Durable storage for the persistent state. A node saves before it answers an RPC or acknowledges a
 * command, so a restarted node never votes twice in one term or forgets an entry it acknowledged.
 */
export interface RaftStorage {
  load(): Promise<RaftHardState | undefined>;
  save(state: RaftHardState): Promise<void>;
}

/** Keeps the state in memory: for tests, where a "restart" reuses the same storage object. */
export class MemoryRaftStorage implements RaftStorage {
  private state: RaftHardState | undefined;

  async load(): Promise<RaftHardState | undefined> {
    return this.state ? structuredClone(this.state) : undefined;
  }

  async save(state: RaftHardState): Promise<void> {
    this.state = structuredClone(state);
  }
}

/** Writes the state as JSON to a file, through a temporary file and a rename so a crash never tears it. */
export class FileRaftStorage implements RaftStorage {
  constructor(private readonly path: string) {}

  async load(): Promise<RaftHardState | undefined> {
    try {
      return JSON.parse(await readFile(this.path, 'utf8')) as RaftHardState;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return undefined;
      throw err;
    }
  }

  async save(state: RaftHardState): Promise<void> {
    const tmp = `${this.path}.tmp`;
    await writeFile(tmp, JSON.stringify(state), { flush: true });
    await rename(tmp, this.path);
  }
}

/** A command was sent to a node that is not the leader, or the leader lost its term before the result. */
export class NotLeaderError extends Error {
  constructor(
    readonly leaderId: string | undefined,
    message = 'This Raft node is not the leader',
  ) {
    super(message);
    this.name = 'NotLeaderError';
  }
}

/** A command was proposed for a term that is no longer the node's current term. */
export class StaleTermError extends Error {
  constructor(
    readonly expectedTerm: number,
    readonly currentTerm: number,
  ) {
    super(`Proposal for term ${expectedTerm} refused; the current term is ${currentTerm}`);
    this.name = 'StaleTermError';
  }
}

export interface ProposeOptions {
  /** Refuse the command unless the node still leads in this term (fences a deposed proposer). */
  expectedTerm?: number;
  /** Reject if the command has not been applied by then. Default 5 000 ms. */
  timeoutMs?: number;
}

export interface ProposeResult {
  index: number;
  term: number;
  /** What `apply` returned for the entry. */
  result: unknown;
}

export interface RaftNodeOptions {
  id: string;
  peers: readonly string[];
  transport: RaftTransport;
  /** Defaults to MemoryRaftStorage. */
  storage?: RaftStorage;
  electionMinMs?: number;
  electionMaxMs?: number;
  heartbeatMs?: number;
  /** Called once per committed entry, in log order; its return value resolves the matching `propose`. */
  apply?: (entry: RaftLogEntry, index: number) => unknown;
  /** The state machine as of the last applied entry; with it the log is compacted every snapshotThreshold entries. */
  takeSnapshot?: () => unknown;
  /** Replaces the state machine with a snapshot (an empty state when `data` is undefined), on start and on InstallSnapshot. */
  restoreSnapshot?: (data: unknown, index: number) => void;
  /** Applied entries kept in the log before a snapshot replaces them. Default 1 000. */
  snapshotThreshold?: number;
  /** Most entries in one AppendEntries request. Default 500. */
  maxEntriesPerRequest?: number;
  /** Ask for pre-votes before starting an election. Default true. */
  preVote?: boolean;
  /** A leader that has not heard from a majority within electionMaxMs steps down. Default true. */
  checkQuorum?: boolean;
  /** Called after every change of role, term or known leader. */
  onStateChange?: (state: RaftState, term: number, leaderId: string | undefined) => void;
  random?: () => number;
  now?: () => number;
}

export type RaftState = 'follower' | 'candidate' | 'leader';

interface Pending {
  term: number;
  resolve: (r: ProposeResult) => void;
  reject: (err: Error) => void;
  timer: NodeJS.Timeout;
}

/**
 * One member of a Raft quorum (Ongaro and Ousterhout, "In Search of an Understandable Consensus
 * Algorithm"): leader election with randomized timeouts and pre-votes, log replication with consistency
 * checks, commitment by majority of entries from the leader's own term, check-quorum so a leader cut off
 * from the majority steps down, and log compaction through snapshots. Log indexes start at 1.
 *
 * Every change to the state runs on one serial queue, so an RPC that arrives while another is waiting on
 * storage never sees half an update.
 */
export class RaftNode {
  readonly id: string;
  readonly peers: readonly string[];
  state: RaftState = 'follower';
  currentTerm = 0;
  votedFor: string | undefined;
  /** Entries after the snapshot. */
  readonly log: RaftLogEntry[] = [];
  commitIndex = 0;
  leaderId: string | undefined;
  snapshotIndex = 0;
  snapshotTerm = 0;

  private snapshotData: unknown;
  private readonly transport: RaftTransport;
  private readonly storage: RaftStorage;
  private readonly electionMinMs: number;
  private readonly electionMaxMs: number;
  private readonly heartbeatMs: number;
  private readonly options: RaftNodeOptions;
  private readonly random: () => number;
  private readonly now: () => number;
  private readonly queue = new SerialQueue();
  private electionTimer: NodeJS.Timeout | undefined;
  private heartbeatTimer: NodeJS.Timeout | undefined;
  private stopped = true;
  private dirty = false;
  private appliedIndex = 0;
  private leaderSince = 0;
  /** When this node last heard from a valid leader (or, as leader, became one). */
  private lastLeaderContact = -Infinity;
  private readonly nextIndex = new Map<string, number>();
  private readonly matchIndex = new Map<string, number>();
  /** When each peer last answered this leader in its current term. */
  private readonly lastAck = new Map<string, number>();
  /** Peers with a request in flight; the next heartbeat skips them instead of piling up. */
  private readonly inFlight = new Set<string>();
  private readonly pending = new Map<number, Pending>();

  constructor(options: RaftNodeOptions) {
    this.options = options;
    this.id = options.id;
    this.peers = [...options.peers];
    this.transport = options.transport;
    this.storage = options.storage ?? new MemoryRaftStorage();
    this.electionMinMs = options.electionMinMs ?? 150;
    this.electionMaxMs = options.electionMaxMs ?? 300;
    this.heartbeatMs = options.heartbeatMs ?? 50;
    this.random = options.random ?? Math.random;
    this.now = options.now ?? (() => performance.now());
  }

  get lastLogIndex(): number {
    return this.snapshotIndex + this.log.length;
  }

  get lastLogTerm(): number {
    return this.log.at(-1)?.term ?? this.snapshotTerm;
  }

  /** The index of the last entry handed to `apply`. */
  get lastApplied(): number {
    return this.appliedIndex;
  }

  get isStopped(): boolean {
    return this.stopped;
  }

  private get quorum(): number {
    return Math.floor((this.peers.length + 1) / 2) + 1;
  }

  /** Term of the entry at `index`: 0 before the log, undefined if compacted away or missing. */
  termAt(index: number): number | undefined {
    if (index === 0) return 0;
    if (index === this.snapshotIndex) return this.snapshotTerm;
    if (index < this.snapshotIndex) return undefined;
    return this.log[index - this.snapshotIndex - 1]?.term;
  }

  private entryAt(index: number): RaftLogEntry | undefined {
    return index > this.snapshotIndex ? this.log[index - this.snapshotIndex - 1] : undefined;
  }

  /** Drops every entry from `index` on (index > snapshotIndex). */
  private truncateFrom(index: number): void {
    this.log.splice(index - this.snapshotIndex - 1);
    this.dirty = true;
    for (const [i, p] of this.pending) {
      if (i >= index) {
        this.pending.delete(i);
        clearTimeout(p.timer);
        p.reject(new NotLeaderError(this.leaderId, 'The entry was overwritten by a newer leader'));
      }
    }
  }

  /**
   * True while this node leads and a majority answered it within `windowMs` (default electionMinMs).
   * With pre-votes no other node can win an election in that window, so it is safe to act as leader.
   */
  hasQuorumContact(windowMs = this.electionMinMs): boolean {
    if (this.state !== 'leader' || this.stopped) return false;
    if (this.peers.length === 0) return true;
    const now = this.now();
    if (now - this.leaderSince < windowMs) return true;
    const recent = [...this.lastAck.values()].filter((t) => now - t < windowMs).length;
    return recent + 1 >= this.quorum;
  }

  /** Loads the persistent state, restores the snapshot, then starts as a follower. */
  async start(): Promise<void> {
    if (!this.stopped) return;
    const saved = await this.storage.load();
    this.log.splice(0);
    this.snapshotIndex = 0;
    this.snapshotTerm = 0;
    this.snapshotData = undefined;
    if (saved) {
      this.currentTerm = saved.currentTerm;
      this.votedFor = saved.votedFor ?? undefined;
      if (saved.snapshot) {
        this.snapshotIndex = saved.snapshot.index;
        this.snapshotTerm = saved.snapshot.term;
        this.snapshotData = saved.snapshot.data;
      }
      this.log.push(...saved.log);
    }
    this.options.restoreSnapshot?.(this.snapshotData, this.snapshotIndex);
    // Commit and apply progress past the snapshot is volatile: the leader tells this node again.
    this.commitIndex = this.snapshotIndex;
    this.appliedIndex = this.snapshotIndex;
    this.state = 'follower';
    this.leaderId = undefined;
    this.lastLeaderContact = -Infinity;
    this.stopped = false;
    this.dirty = false;
    this.notify();
    this.resetElectionTimer();
  }

  /** Stops timers and stops answering RPCs, like a crashed process. Start again to recover. */
  stop(): void {
    this.stopped = true;
    this.state = 'follower';
    this.leaderId = undefined;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.electionTimer = undefined;
    this.heartbeatTimer = undefined;
    this.rejectPending('The Raft node stopped');
  }

  private rejectPending(message: string): void {
    for (const p of this.pending.values()) {
      clearTimeout(p.timer);
      p.reject(new NotLeaderError(this.leaderId, message));
    }
    this.pending.clear();
  }

  private notify(): void {
    this.options.onStateChange?.(this.state, this.currentTerm, this.leaderId);
  }

  private async persist(): Promise<void> {
    if (!this.dirty) return;
    this.dirty = false;
    await this.storage.save({
      currentTerm: this.currentTerm,
      votedFor: this.votedFor ?? null,
      log: this.log,
      ...(this.snapshotIndex > 0
        ? { snapshot: { index: this.snapshotIndex, term: this.snapshotTerm, data: this.snapshotData } }
        : {}),
    });
  }

  private resetElectionTimer(): void {
    if (this.stopped) return;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    const span = this.electionMaxMs - this.electionMinMs;
    const delay = this.electionMinMs + Math.floor(this.random() * span);
    this.electionTimer = setTimeout(() => void this.onElectionTimeout(), delay);
    this.electionTimer.unref();
  }

  /** Steps down to follower; a higher term also clears the vote. The caller persists. */
  private stepDown(term: number, leaderId?: string): void {
    const changed = term > this.currentTerm || this.state !== 'follower' || this.leaderId !== leaderId;
    const wasLeader = this.state === 'leader';
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = undefined;
      this.dirty = true;
    }
    this.state = 'follower';
    this.leaderId = leaderId;
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = undefined;
    if (wasLeader) this.rejectPending('Leadership lost before the entry was applied; its outcome is unknown');
    this.resetElectionTimer();
    if (changed) this.notify();
  }

  private voteRequest(term: number, preVote: boolean): RequestVoteRequest {
    return {
      term,
      candidateId: this.id,
      lastLogIndex: this.lastLogIndex,
      lastLogTerm: this.lastLogTerm,
      ...(preVote ? { preVote: true } : {}),
    };
  }

  /** Collects votes for `request`; resolves true once a quorum grants (counting this node). */
  private gatherVotes(request: RequestVoteRequest, stillWanted: () => boolean): Promise<boolean> {
    return new Promise((resolve) => {
      let votes = 1;
      let answered = 0;
      if (votes >= this.quorum) {
        resolve(true);
        return;
      }
      for (const peer of this.peers) {
        void this.transport
          .requestVote(peer, request)
          .then(
            (response) =>
              this.queue.run(async () => {
                if (this.stopped) return;
                if (response.term > this.currentTerm && !(request.preVote && response.voteGranted)) {
                  this.stepDown(response.term);
                  await this.persist();
                  return;
                }
                if (response.voteGranted && stillWanted()) votes += 1;
              }),
            () => undefined, // an unreachable peer grants nothing
          )
          .finally(() => {
            answered += 1;
            if (votes >= this.quorum) resolve(true);
            else if (answered === this.peers.length) resolve(false);
          });
      }
    });
  }

  private onElectionTimeout(): Promise<void> {
    if (this.stopped || this.state === 'leader') return Promise.resolve();
    // Keep the timer running: if this round elects nobody, the next timeout tries again.
    this.resetElectionTimer();
    if (this.options.preVote === false) return this.startElection();
    const term = this.currentTerm;
    return this.gatherVotes(this.voteRequest(term + 1, true), () => this.currentTerm === term).then(
      (granted) => {
        if (granted && !this.stopped && this.state !== 'leader' && this.currentTerm === term) {
          return this.startElection();
        }
        return undefined;
      },
    );
  }

  private startElection(): Promise<void> {
    return this.queue.run(async () => {
      if (this.stopped || this.state === 'leader') return;
      this.state = 'candidate';
      this.currentTerm += 1;
      this.votedFor = this.id;
      this.leaderId = undefined;
      this.dirty = true;
      await this.persist();
      this.notify();
      // A split vote elects nobody; the next timeout starts another election in a new term.
      this.resetElectionTimer();
      const term = this.currentTerm;
      const stillCandidate = (): boolean => this.state === 'candidate' && this.currentTerm === term;
      if (this.peers.length === 0) {
        this.becomeLeader();
        return;
      }
      void this.gatherVotes(this.voteRequest(term, false), stillCandidate).then((won) =>
        this.queue.run(async () => {
          if (won && stillCandidate() && !this.stopped) this.becomeLeader();
        }),
      );
    });
  }

  private becomeLeader(): void {
    this.state = 'leader';
    this.leaderId = this.id;
    this.leaderSince = this.now();
    this.lastLeaderContact = this.leaderSince;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    this.electionTimer = undefined;
    for (const peer of this.peers) {
      this.nextIndex.set(peer, this.lastLogIndex + 1);
      this.matchIndex.set(peer, 0);
    }
    this.lastAck.clear();
    this.inFlight.clear();
    this.heartbeatTimer = setInterval(() => this.tick(), this.heartbeatMs);
    this.heartbeatTimer.unref();
    this.notify();
    this.replicate();
  }

  private tick(): void {
    if (this.state !== 'leader' || this.stopped) return;
    if (
      this.options.checkQuorum !== false &&
      this.peers.length > 0 &&
      !this.hasQuorumContact(this.electionMaxMs)
    ) {
      void this.queue.run(async () => {
        if (this.state !== 'leader' || this.hasQuorumContact(this.electionMaxMs)) return;
        this.stepDown(this.currentTerm);
        await this.persist();
      });
      return;
    }
    this.replicate();
  }

  async requestVote(request: RequestVoteRequest): Promise<RequestVoteResponse> {
    return this.queue.run(async () => {
      if (this.stopped) throw new Error(`Raft node ${this.id} is stopped`);
      const upToDate =
        request.lastLogTerm > this.lastLogTerm ||
        (request.lastLogTerm === this.lastLogTerm && request.lastLogIndex >= this.lastLogIndex);
      if (request.preVote) {
        // Grant only if this node would vote that way too and has not heard from a live leader lately.
        const leaderAlive =
          this.state === 'leader' || this.now() - this.lastLeaderContact < this.electionMinMs;
        return {
          term: this.currentTerm,
          voteGranted: request.term > this.currentTerm && upToDate && !leaderAlive,
        };
      }
      if (request.term > this.currentTerm) this.stepDown(request.term);
      let voteGranted = false;
      if (request.term === this.currentTerm) {
        if ((this.votedFor === undefined || this.votedFor === request.candidateId) && upToDate) {
          if (this.votedFor !== request.candidateId) this.dirty = true;
          this.votedFor = request.candidateId;
          voteGranted = true;
          this.resetElectionTimer();
        }
      }
      await this.persist();
      return { term: this.currentTerm, voteGranted };
    });
  }

  /** Accepts a valid leader for `term`; the caller persists. */
  private followLeader(term: number, leaderId: string): void {
    this.lastLeaderContact = this.now();
    if (term > this.currentTerm || this.state !== 'follower' || this.leaderId !== leaderId) {
      this.stepDown(term, leaderId);
    } else {
      this.resetElectionTimer();
    }
  }

  async appendEntries(request: AppendEntriesRequest): Promise<AppendEntriesResponse> {
    return this.queue.run(async () => {
      if (this.stopped) throw new Error(`Raft node ${this.id} is stopped`);
      // A leader from an older term is stale: refuse it, and tell it the current term so it steps down.
      if (request.term < this.currentTerm) {
        return { term: this.currentTerm, success: false, matchIndex: this.lastLogIndex };
      }
      this.followLeader(request.term, request.leaderId);

      let { prevLogIndex, prevLogTerm, entries } = request;
      // Entries up to the snapshot are committed, so they match the leader's: skip them.
      if (prevLogIndex < this.snapshotIndex) {
        const skip = this.snapshotIndex - prevLogIndex;
        if (entries.length <= skip) {
          await this.persist();
          return { term: this.currentTerm, success: true, matchIndex: prevLogIndex + entries.length };
        }
        entries = entries.slice(skip);
        prevLogIndex = this.snapshotIndex;
        prevLogTerm = this.snapshotTerm;
      }

      if (prevLogIndex > this.lastLogIndex) {
        await this.persist();
        return { term: this.currentTerm, success: false, matchIndex: this.lastLogIndex };
      }
      if (this.termAt(prevLogIndex) !== prevLogTerm) {
        // The entry at prevLogIndex conflicts, so everything from it on goes.
        this.truncateFrom(prevLogIndex);
        await this.persist();
        return { term: this.currentTerm, success: false, matchIndex: prevLogIndex - 1 };
      }

      for (let i = 0; i < entries.length; i++) {
        const index = prevLogIndex + i + 1;
        const entry = entries[i]!;
        const existing = this.entryAt(index);
        if (existing && existing.term === entry.term) continue;
        if (existing) this.truncateFrom(index);
        this.log.push(...entries.slice(i));
        this.dirty = true;
        break;
      }
      await this.persist();

      // Only what this request proved matches the leader may be committed, not entries past it.
      const lastNew = prevLogIndex + entries.length;
      if (request.leaderCommit > this.commitIndex) {
        this.commitIndex = Math.max(this.commitIndex, Math.min(request.leaderCommit, lastNew));
        await this.applyCommitted();
      }
      return { term: this.currentTerm, success: true, matchIndex: lastNew };
    });
  }

  async installSnapshot(request: InstallSnapshotRequest): Promise<InstallSnapshotResponse> {
    return this.queue.run(async () => {
      if (this.stopped) throw new Error(`Raft node ${this.id} is stopped`);
      if (request.term < this.currentTerm) return { term: this.currentTerm, matchIndex: this.lastLogIndex };
      this.followLeader(request.term, request.leaderId);
      const index = request.lastIncludedIndex;
      if (index <= this.appliedIndex) {
        // Already applied: those entries are committed and equal to the leader's.
        await this.persist();
        return { term: this.currentTerm, matchIndex: index };
      }
      if (this.termAt(index) === request.lastIncludedTerm) {
        this.log.splice(0, index - this.snapshotIndex);
      } else {
        this.log.splice(0);
      }
      this.snapshotIndex = index;
      this.snapshotTerm = request.lastIncludedTerm;
      this.snapshotData = request.data;
      this.dirty = true;
      await this.persist();
      this.options.restoreSnapshot?.(request.data, index);
      this.appliedIndex = index;
      this.commitIndex = Math.max(this.commitIndex, index);
      await this.applyCommitted();
      return { term: this.currentTerm, matchIndex: index };
    });
  }

  /**
   * Appends a command on the leader. Resolves with its log index once it is stored locally, or null on a
   * follower or candidate; it commits once a majority holds it (see `apply` and `commitIndex`).
   */
  async append(command: unknown): Promise<number | null> {
    return this.queue.run(async () => {
      if (this.stopped || this.state !== 'leader') return null;
      return this.appendLocal(command);
    });
  }

  private async appendLocal(command: unknown): Promise<number> {
    this.log.push({ term: this.currentTerm, command });
    this.dirty = true;
    await this.persist();
    const index = this.lastLogIndex;
    if (this.peers.length === 0) await this.advanceCommitIndex();
    this.replicate();
    return index;
  }

  /**
   * Appends a command on the leader and resolves once it is committed and applied, with what `apply`
   * returned. Rejects with NotLeaderError on a non-leader or when leadership is lost first (the outcome
   * is then unknown: a newer leader may still commit it), and with StaleTermError for an old term.
   */
  propose(command: unknown, options: ProposeOptions = {}): Promise<ProposeResult> {
    return new Promise<ProposeResult>((resolve, reject) => {
      void this.queue
        .run(async () => {
          if (this.stopped || this.state !== 'leader') throw new NotLeaderError(this.leaderId);
          if (options.expectedTerm !== undefined && options.expectedTerm !== this.currentTerm) {
            throw new StaleTermError(options.expectedTerm, this.currentTerm);
          }
          const term = this.currentTerm;
          const index = this.lastLogIndex + 1;
          const timer = setTimeout(() => {
            if (this.pending.get(index)?.timer === timer) {
              this.pending.delete(index);
              reject(new NotLeaderError(this.leaderId, `Entry ${index} was not committed in time`));
            }
          }, options.timeoutMs ?? 5_000);
          timer.unref();
          this.pending.set(index, { term, resolve, reject, timer });
          await this.appendLocal(command);
        })
        .catch(reject);
    });
  }

  private replicate(): void {
    if (this.state !== 'leader' || this.stopped) return;
    const max = this.options.maxEntriesPerRequest ?? 500;
    for (const peer of this.peers) {
      if (this.inFlight.has(peer)) continue;
      const term = this.currentTerm;
      const next = this.nextIndex.get(peer) ?? this.lastLogIndex + 1;
      if (next <= this.snapshotIndex) {
        this.sendSnapshot(peer, term);
        continue;
      }
      this.inFlight.add(peer);
      let again = false;
      const prevLogIndex = next - 1;
      const from = prevLogIndex - this.snapshotIndex;
      const request: AppendEntriesRequest = {
        term,
        leaderId: this.id,
        prevLogIndex,
        prevLogTerm: this.termAt(prevLogIndex) ?? 0,
        entries: this.log.slice(from, from + max),
        leaderCommit: this.commitIndex,
      };
      void this.transport
        .appendEntries(peer, request)
        .then(
          (response) =>
            this.queue.run(async () => {
              if (this.stopped) return;
              if (response.term > this.currentTerm) {
                this.stepDown(response.term);
                await this.persist();
                return;
              }
              // An answer to an older term's request says nothing about this term's log.
              if (this.state !== 'leader' || this.currentTerm !== term) return;
              this.lastAck.set(peer, this.now());
              if (response.success) {
                this.matchIndex.set(peer, Math.max(this.matchIndex.get(peer) ?? 0, response.matchIndex));
                this.nextIndex.set(peer, Math.max(this.nextIndex.get(peer) ?? 1, response.matchIndex + 1));
                await this.advanceCommitIndex();
              } else {
                // Back up past the mismatch, using the follower's hint to skip ahead.
                this.nextIndex.set(peer, Math.max(1, Math.min(next - 1, response.matchIndex + 1)));
              }
              // More to send (a long log, a mismatch or entries that arrived meanwhile): keep going now.
              again = (this.nextIndex.get(peer) ?? 0) <= this.lastLogIndex;
            }),
          () => undefined, // retried on the next heartbeat
        )
        .finally(() => {
          this.inFlight.delete(peer);
          if (again) setImmediate(() => this.replicate());
        });
    }
  }

  private sendSnapshot(peer: string, term: number): void {
    const send = this.transport.installSnapshot?.bind(this.transport);
    if (!send) return;
    this.inFlight.add(peer);
    const request: InstallSnapshotRequest = {
      term,
      leaderId: this.id,
      lastIncludedIndex: this.snapshotIndex,
      lastIncludedTerm: this.snapshotTerm,
      data: this.snapshotData,
    };
    void send(peer, request)
      .then(
        (response) =>
          this.queue.run(async () => {
            if (this.stopped) return;
            if (response.term > this.currentTerm) {
              this.stepDown(response.term);
              await this.persist();
              return;
            }
            if (this.state !== 'leader' || this.currentTerm !== term) return;
            this.lastAck.set(peer, this.now());
            this.matchIndex.set(peer, Math.max(this.matchIndex.get(peer) ?? 0, response.matchIndex));
            this.nextIndex.set(peer, Math.max(this.nextIndex.get(peer) ?? 1, response.matchIndex + 1));
            await this.advanceCommitIndex();
          }),
        () => undefined,
      )
      .finally(() => this.inFlight.delete(peer));
  }

  private async advanceCommitIndex(): Promise<void> {
    for (let index = this.lastLogIndex; index > this.commitIndex; index--) {
      // Entries from earlier terms commit only indirectly, when an entry of this term above them does.
      if (this.termAt(index) !== this.currentTerm) break;
      const replicated = 1 + [...this.matchIndex.values()].filter((match) => match >= index).length;
      if (replicated >= this.quorum) {
        this.commitIndex = index;
        await this.applyCommitted();
        return;
      }
    }
  }

  private async applyCommitted(): Promise<void> {
    while (this.appliedIndex < this.commitIndex) {
      const index = this.appliedIndex + 1;
      const entry = this.entryAt(index);
      if (!entry) break;
      this.appliedIndex = index;
      let result: unknown;
      let failure: Error | undefined;
      try {
        result = this.options.apply?.(entry, index);
      } catch (err) {
        failure = err as Error;
      }
      const pending = this.pending.get(index);
      if (pending) {
        this.pending.delete(index);
        clearTimeout(pending.timer);
        if (pending.term !== entry.term) {
          pending.reject(new NotLeaderError(this.leaderId, 'The entry was overwritten by a newer leader'));
        } else if (failure) {
          pending.reject(failure);
        } else {
          pending.resolve({ index, term: entry.term, result });
        }
      }
    }
    await this.maybeSnapshot();
  }

  private async maybeSnapshot(): Promise<void> {
    const take = this.options.takeSnapshot;
    if (!take) return;
    const threshold = this.options.snapshotThreshold ?? 1_000;
    if (this.appliedIndex - this.snapshotIndex < threshold) return;
    const index = this.appliedIndex;
    const term = this.termAt(index);
    if (term === undefined) return;
    this.snapshotData = take();
    this.log.splice(0, index - this.snapshotIndex);
    this.snapshotIndex = index;
    this.snapshotTerm = term;
    this.dirty = true;
    await this.persist();
  }
}
