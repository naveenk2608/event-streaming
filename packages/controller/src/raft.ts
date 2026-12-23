import { rename, readFile, writeFile } from 'node:fs/promises';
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

export interface RaftTransport {
  requestVote(peer: string, request: RequestVoteRequest): Promise<RequestVoteResponse>;
  appendEntries(peer: string, request: AppendEntriesRequest): Promise<AppendEntriesResponse>;
}

/** What a node must keep across restarts (Raft's persistent state): term, vote and log. */
export interface RaftHardState {
  currentTerm: number;
  votedFor: string | null;
  log: RaftLogEntry[];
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

export interface RaftNodeOptions {
  id: string;
  peers: readonly string[];
  transport: RaftTransport;
  /** Defaults to MemoryRaftStorage. */
  storage?: RaftStorage;
  electionMinMs?: number;
  electionMaxMs?: number;
  heartbeatMs?: number;
  /** Called once per committed entry, in log order. */
  apply?: (entry: RaftLogEntry, index: number) => void;
  random?: () => number;
}

export type RaftState = 'follower' | 'candidate' | 'leader';

/**
 * One member of a Raft quorum (Ongaro and Ousterhout, "In Search of an Understandable Consensus
 * Algorithm"): leader election with randomized timeouts, log replication with consistency checks, and
 * commitment by majority of entries from the leader's own term. Log indexes start at 1.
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
  readonly log: RaftLogEntry[] = [];
  commitIndex = 0;
  leaderId: string | undefined;

  private readonly transport: RaftTransport;
  private readonly storage: RaftStorage;
  private readonly electionMinMs: number;
  private readonly electionMaxMs: number;
  private readonly heartbeatMs: number;
  private readonly apply: ((entry: RaftLogEntry, index: number) => void) | undefined;
  private readonly random: () => number;
  private readonly queue = new SerialQueue();
  private electionTimer: NodeJS.Timeout | undefined;
  private heartbeatTimer: NodeJS.Timeout | undefined;
  private stopped = true;
  private appliedIndex = 0;
  private readonly nextIndex = new Map<string, number>();
  private readonly matchIndex = new Map<string, number>();
  /** Peers with an AppendEntries in flight; the next heartbeat skips them instead of piling up. */
  private readonly inFlight = new Set<string>();

  constructor(options: RaftNodeOptions) {
    this.id = options.id;
    this.peers = [...options.peers];
    this.transport = options.transport;
    this.storage = options.storage ?? new MemoryRaftStorage();
    this.electionMinMs = options.electionMinMs ?? 150;
    this.electionMaxMs = options.electionMaxMs ?? 300;
    this.heartbeatMs = options.heartbeatMs ?? 50;
    this.apply = options.apply;
    this.random = options.random ?? Math.random;
  }

  get lastLogIndex(): number {
    return this.log.length;
  }

  get lastLogTerm(): number {
    return this.log.at(-1)?.term ?? 0;
  }

  private get quorum(): number {
    return Math.floor((this.peers.length + 1) / 2) + 1;
  }

  /** Loads the persistent state, then starts as a follower. */
  async start(): Promise<void> {
    if (!this.stopped) return;
    const saved = await this.storage.load();
    if (saved) {
      this.currentTerm = saved.currentTerm;
      this.votedFor = saved.votedFor ?? undefined;
      this.log.splice(0, this.log.length, ...saved.log);
    }
    // Commit and apply progress is volatile: the leader tells this node again.
    this.commitIndex = 0;
    this.appliedIndex = 0;
    this.state = 'follower';
    this.leaderId = undefined;
    this.stopped = false;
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
  }

  get isStopped(): boolean {
    return this.stopped;
  }

  private persist(): Promise<void> {
    return this.storage.save({
      currentTerm: this.currentTerm,
      votedFor: this.votedFor ?? null,
      log: this.log,
    });
  }

  private resetElectionTimer(): void {
    if (this.stopped) return;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    const span = this.electionMaxMs - this.electionMinMs;
    const delay = this.electionMinMs + Math.floor(this.random() * span);
    this.electionTimer = setTimeout(() => void this.startElection(), delay);
    this.electionTimer.unref();
  }

  /** Steps down to follower; a higher term also clears the vote. The caller persists. */
  private stepDown(term: number, leaderId?: string): void {
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = undefined;
    }
    this.state = 'follower';
    this.leaderId = leaderId;
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = undefined;
    this.resetElectionTimer();
  }

  private startElection(): Promise<void> {
    return this.queue.run(async () => {
      if (this.stopped || this.state === 'leader') return;
      this.state = 'candidate';
      this.currentTerm += 1;
      this.votedFor = this.id;
      this.leaderId = undefined;
      await this.persist();
      // A split vote elects nobody; the next timeout starts another election in a new term.
      this.resetElectionTimer();
      const term = this.currentTerm;
      const request: RequestVoteRequest = {
        term,
        candidateId: this.id,
        lastLogIndex: this.lastLogIndex,
        lastLogTerm: this.lastLogTerm,
      };
      let votes = 1;
      if (votes >= this.quorum) this.becomeLeader();
      for (const peer of this.peers) {
        void this.transport.requestVote(peer, request).then(
          (response) =>
            this.queue.run(async () => {
              if (this.stopped) return;
              if (response.term > this.currentTerm) {
                this.stepDown(response.term);
                await this.persist();
                return;
              }
              if (this.state !== 'candidate' || this.currentTerm !== term || !response.voteGranted) return;
              votes += 1;
              if (votes >= this.quorum) this.becomeLeader();
            }),
          () => undefined, // an unreachable peer grants nothing
        );
      }
    });
  }

  private becomeLeader(): void {
    this.state = 'leader';
    this.leaderId = this.id;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    this.electionTimer = undefined;
    for (const peer of this.peers) {
      this.nextIndex.set(peer, this.lastLogIndex + 1);
      this.matchIndex.set(peer, 0);
    }
    this.inFlight.clear();
    this.heartbeatTimer = setInterval(() => this.replicate(), this.heartbeatMs);
    this.heartbeatTimer.unref();
    this.replicate();
  }

  async requestVote(request: RequestVoteRequest): Promise<RequestVoteResponse> {
    return this.queue.run(async () => {
      if (this.stopped) throw new Error(`Raft node ${this.id} is stopped`);
      if (request.term > this.currentTerm) this.stepDown(request.term);
      let voteGranted = false;
      if (request.term === this.currentTerm) {
        const upToDate =
          request.lastLogTerm > this.lastLogTerm ||
          (request.lastLogTerm === this.lastLogTerm && request.lastLogIndex >= this.lastLogIndex);
        if ((this.votedFor === undefined || this.votedFor === request.candidateId) && upToDate) {
          this.votedFor = request.candidateId;
          voteGranted = true;
          this.resetElectionTimer();
        }
      }
      await this.persist();
      return { term: this.currentTerm, voteGranted };
    });
  }

  async appendEntries(request: AppendEntriesRequest): Promise<AppendEntriesResponse> {
    return this.queue.run(async () => {
      if (this.stopped) throw new Error(`Raft node ${this.id} is stopped`);
      // A leader from an older term is stale: refuse it, and tell it the current term so it steps down.
      if (request.term < this.currentTerm) {
        return { term: this.currentTerm, success: false, matchIndex: this.lastLogIndex };
      }
      this.stepDown(request.term, request.leaderId);

      if (request.prevLogIndex > this.lastLogIndex) {
        await this.persist();
        return { term: this.currentTerm, success: false, matchIndex: this.lastLogIndex };
      }
      if (request.prevLogIndex > 0 && this.log[request.prevLogIndex - 1]?.term !== request.prevLogTerm) {
        // The entry at prevLogIndex conflicts, so everything from it on goes.
        this.log.splice(request.prevLogIndex - 1);
        await this.persist();
        return { term: this.currentTerm, success: false, matchIndex: request.prevLogIndex - 1 };
      }

      for (let i = 0; i < request.entries.length; i++) {
        const index = request.prevLogIndex + i + 1;
        const entry = request.entries[i]!;
        const existing = this.log[index - 1];
        if (existing && existing.term === entry.term) continue;
        this.log.splice(index - 1);
        this.log.push(...request.entries.slice(i));
        break;
      }
      await this.persist();

      // Only what this request proved matches the leader may be committed, not entries past it.
      const lastNew = request.prevLogIndex + request.entries.length;
      if (request.leaderCommit > this.commitIndex) {
        this.commitIndex = Math.min(request.leaderCommit, lastNew);
        this.applyCommitted();
      }
      return { term: this.currentTerm, success: true, matchIndex: lastNew };
    });
  }

  /**
   * Appends a command on the leader. Resolves with its log index once it is stored locally, or null on a
   * follower or candidate; it commits once a majority holds it (see `apply` and `commitIndex`).
   */
  async append(command: unknown): Promise<number | null> {
    return this.queue.run(async () => {
      if (this.stopped || this.state !== 'leader') return null;
      this.log.push({ term: this.currentTerm, command });
      await this.persist();
      const index = this.lastLogIndex;
      if (this.peers.length === 0) this.advanceCommitIndex();
      this.replicate();
      return index;
    });
  }

  private replicate(): void {
    if (this.state !== 'leader' || this.stopped) return;
    for (const peer of this.peers) {
      if (this.inFlight.has(peer)) continue;
      this.inFlight.add(peer);
      const term = this.currentTerm;
      const next = this.nextIndex.get(peer) ?? this.lastLogIndex + 1;
      const prevLogIndex = next - 1;
      const request: AppendEntriesRequest = {
        term,
        leaderId: this.id,
        prevLogIndex,
        prevLogTerm: prevLogIndex > 0 ? (this.log[prevLogIndex - 1]?.term ?? 0) : 0,
        entries: this.log.slice(prevLogIndex),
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
              if (response.success) {
                this.matchIndex.set(peer, Math.max(this.matchIndex.get(peer) ?? 0, response.matchIndex));
                this.nextIndex.set(peer, Math.max(this.nextIndex.get(peer) ?? 1, response.matchIndex + 1));
                this.advanceCommitIndex();
              } else {
                // Back up past the mismatch, using the follower's hint to skip ahead.
                this.nextIndex.set(peer, Math.max(1, Math.min(next - 1, response.matchIndex + 1)));
              }
            }),
          () => undefined, // retried on the next heartbeat
        )
        .finally(() => this.inFlight.delete(peer));
    }
  }

  private advanceCommitIndex(): void {
    for (let index = this.lastLogIndex; index > this.commitIndex; index--) {
      // Entries from earlier terms commit only indirectly, when an entry of this term above them does.
      if (this.log[index - 1]?.term !== this.currentTerm) break;
      const replicated = 1 + [...this.matchIndex.values()].filter((match) => match >= index).length;
      if (replicated >= this.quorum) {
        this.commitIndex = index;
        this.applyCommitted();
        return;
      }
    }
  }

  private applyCommitted(): void {
    while (this.appliedIndex < this.commitIndex) {
      this.appliedIndex += 1;
      const entry = this.log[this.appliedIndex - 1];
      if (entry) this.apply?.(entry, this.appliedIndex);
    }
  }
}
