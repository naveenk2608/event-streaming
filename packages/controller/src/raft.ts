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
  matchIndex: number;
}

export interface RaftTransport {
  requestVote(peer: string, request: RequestVoteRequest): Promise<RequestVoteResponse>;
  appendEntries(peer: string, request: AppendEntriesRequest): Promise<AppendEntriesResponse>;
}

export interface RaftNodeOptions {
  id: string;
  peers: readonly string[];
  transport: RaftTransport;
  electionMinMs?: number;
  electionMaxMs?: number;
  heartbeatMs?: number;
  apply?: (entry: RaftLogEntry, index: number) => void;
  random?: () => number;
}

export type RaftState = 'follower' | 'candidate' | 'leader';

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
  private readonly electionMinMs: number;
  private readonly electionMaxMs: number;
  private readonly heartbeatMs: number;
  private readonly apply: ((entry: RaftLogEntry, index: number) => void) | undefined;
  private readonly random: () => number;
  private electionTimer: NodeJS.Timeout | undefined;
  private heartbeatTimer: NodeJS.Timeout | undefined;
  private stopped = true;
  private readonly nextIndex = new Map<string, number>();
  private readonly matchIndex = new Map<string, number>();

  constructor(options: RaftNodeOptions) {
    this.id = options.id;
    this.peers = [...options.peers];
    this.transport = options.transport;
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

  start(): void {
    if (!this.stopped) return;
    this.stopped = false;
    this.resetElectionTimer();
  }

  stop(): void {
    this.stopped = true;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
  }

  private resetElectionTimer(): void {
    if (this.stopped) return;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    const span = this.electionMaxMs - this.electionMinMs;
    const delay = this.electionMinMs + Math.floor(this.random() * span);
    this.electionTimer = setTimeout(() => void this.startElection(), delay);
    this.electionTimer.unref();
  }

  private becomeFollower(term: number, leaderId?: string): void {
    this.state = 'follower';
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = undefined;
    }
    this.leaderId = leaderId;
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = undefined;
    this.resetElectionTimer();
  }

  private async startElection(): Promise<void> {
    if (this.stopped || this.state === 'leader') return;
    this.state = 'candidate';
    this.currentTerm += 1;
    this.votedFor = this.id;
    this.leaderId = undefined;
    const electionTerm = this.currentTerm;
    let votes = 1;
    const quorum = Math.floor((this.peers.length + 1) / 2) + 1;

    await Promise.all(
      this.peers.map(async (peer) => {
        if (this.state !== 'candidate' || electionTerm !== this.currentTerm) return;
        try {
          const response = await this.transport.requestVote(peer, {
            term: electionTerm,
            candidateId: this.id,
            lastLogIndex: this.lastLogIndex,
            lastLogTerm: this.lastLogTerm,
          });
          if (response.term > this.currentTerm) {
            this.becomeFollower(response.term);
            return;
          }
          if (response.voteGranted && response.term === this.currentTerm) {
            votes += 1;
            if (votes >= quorum && this.state === 'candidate') this.becomeLeader();
          }
        } catch {
          // A peer that is unavailable cannot grant a vote.
        }
      }),
    );
  }

  private becomeLeader(): void {
    this.state = 'leader';
    this.leaderId = this.id;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    for (const peer of this.peers) {
      this.nextIndex.set(peer, this.lastLogIndex + 1);
      this.matchIndex.set(peer, 0);
    }
    this.heartbeatTimer = setInterval(() => void this.replicate(), this.heartbeatMs);
    this.heartbeatTimer.unref();
    void this.replicate();
  }

  async requestVote(request: RequestVoteRequest): Promise<RequestVoteResponse> {
    if (request.term > this.currentTerm) this.becomeFollower(request.term);
    if (request.term < this.currentTerm) {
      return { term: this.currentTerm, voteGranted: false };
    }
    const upToDate =
      request.lastLogTerm > this.lastLogTerm ||
      (request.lastLogTerm === this.lastLogTerm && request.lastLogIndex >= this.lastLogIndex);
    if ((this.votedFor === undefined || this.votedFor === request.candidateId) && upToDate) {
      this.votedFor = request.candidateId;
      this.resetElectionTimer();
      return { term: this.currentTerm, voteGranted: true };
    }
    return { term: this.currentTerm, voteGranted: false };
  }

  async appendEntries(request: AppendEntriesRequest): Promise<AppendEntriesResponse> {
    if (request.term < this.currentTerm) {
      return { term: this.currentTerm, success: false, matchIndex: 0 };
    }
    if (request.term > this.currentTerm || this.state !== 'follower') {
      this.becomeFollower(request.term, request.leaderId);
    } else {
      this.leaderId = request.leaderId;
      this.resetElectionTimer();
    }

    if (request.prevLogIndex > 0) {
      const prev = this.log[request.prevLogIndex - 1];
      if (!prev || prev.term !== request.prevLogTerm) {
        return { term: this.currentTerm, success: false, matchIndex: this.lastLogIndex };
      }
    }

    for (let i = 0; i < request.entries.length; i += 1) {
      const index = request.prevLogIndex + i + 1;
      const entry = request.entries[i];
      const existing = this.log[index - 1];
      if (!existing) this.log.push(entry);
      else if (existing.term !== entry.term) {
        this.log.splice(index - 1);
        this.log.push(entry);
      }
    }

    if (request.leaderCommit > this.commitIndex) {
      this.commitIndex = Math.min(request.leaderCommit, this.lastLogIndex);
      this.applyCommitted();
    }
    return {
      term: this.currentTerm,
      success: true,
      matchIndex: request.prevLogIndex + request.entries.length,
    };
  }

  append(command: unknown): boolean {
    if (this.state !== 'leader') return false;
    this.log.push({ term: this.currentTerm, command });
    void this.replicate();
    return true;
  }

  private async replicate(): Promise<void> {
    if (this.state !== 'leader' || this.stopped) return;
    const term = this.currentTerm;
    await Promise.all(
      this.peers.map(async (peer) => {
        let next = this.nextIndex.get(peer) ?? this.lastLogIndex + 1;
        const prevIndex = next - 1;
        const prevTerm = prevIndex > 0 ? (this.log[prevIndex - 1]?.term ?? 0) : 0;
        try {
          const response = await this.transport.appendEntries(peer, {
            term,
            leaderId: this.id,
            prevLogIndex: prevIndex,
            prevLogTerm: prevTerm,
            entries: this.log.slice(prevIndex),
            leaderCommit: this.commitIndex,
          });
          if (response.term > this.currentTerm) {
            this.becomeFollower(response.term);
            return;
          }
          if (response.success) {
            this.matchIndex.set(peer, response.matchIndex);
            this.nextIndex.set(peer, response.matchIndex + 1);
            this.advanceCommitIndex();
          } else if (next > 1) {
            next -= 1;
            this.nextIndex.set(peer, next);
          }
        } catch {
          // Retry on the next heartbeat.
        }
      }),
    );
  }

  private advanceCommitIndex(): void {
    const quorum = Math.floor((this.peers.length + 1) / 2) + 1;
    for (let index = this.lastLogIndex; index > this.commitIndex; index -= 1) {
      if (this.log[index - 1]?.term !== this.currentTerm) continue;
      const replicated = 1 + [...this.matchIndex.values()].filter((match) => match >= index).length;
      if (replicated >= quorum) {
        this.commitIndex = index;
        this.applyCommitted();
        break;
      }
    }
  }

  private appliedIndex = 0;

  private applyCommitted(): void {
    for (let index = this.appliedIndex + 1; index <= this.commitIndex; index += 1) {
      const entry = this.log[index - 1];
      if (entry) this.apply?.(entry, index);
    }
    this.appliedIndex = this.commitIndex;
  }
}
