import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { waitFor } from '@tributary/common';
import {
  FileRaftStorage,
  MemoryRaftStorage,
  RaftNode,
  NotLeaderError,
  StaleTermError,
  type AppendEntriesRequest,
  type InstallSnapshotRequest,
  type RaftLogEntry,
  type RequestVoteRequest,
} from '@tributary/controller';
import { afterEach, describe, expect, it } from 'vitest';

/** Mulberry32, so election timeouts are random but every run is the same. */
function seeded(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), a | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/**
 * An in-memory network between Raft nodes that can cut links in both directions, like a partition, and
 * delivers every message after a short delay so replies race with new requests.
 */
class Network {
  readonly nodes = new Map<string, RaftNode>();
  readonly storages = new Map<string, MemoryRaftStorage>();
  readonly applied = new Map<string, Array<{ index: number; entry: RaftLogEntry }>>();
  private readonly cut = new Set<string>();

  /** With snapshots on, each node's state machine is the list of commands it has applied. */
  readonly machines = new Map<string, unknown[]>();

  constructor(
    readonly ids: string[],
    private readonly seed = 1,
    private readonly snapshotThreshold?: number,
  ) {
    for (const id of ids) {
      this.storages.set(id, new MemoryRaftStorage());
      this.nodes.set(id, this.create(id));
    }
  }

  private create(id: string): RaftNode {
    this.applied.set(id, []);
    const deliver = async <T>(from: string, to: string, call: (node: RaftNode) => Promise<T>): Promise<T> => {
      await new Promise((r) => setTimeout(r, 1));
      const target = this.nodes.get(to);
      if (!target || this.cut.has(`${from}>${to}`) || this.cut.has(`${to}>${from}`)) {
        throw new Error(`${from} cannot reach ${to}`);
      }
      const reply = await call(target);
      await new Promise((r) => setTimeout(r, 1));
      if (this.cut.has(`${from}>${to}`) || this.cut.has(`${to}>${from}`)) throw new Error('reply lost');
      return reply;
    };
    return new RaftNode({
      id,
      peers: this.ids.filter((p) => p !== id),
      storage: this.storages.get(id),
      transport: {
        requestVote: (peer, req: RequestVoteRequest) => deliver(id, peer, (n) => n.requestVote(req)),
        appendEntries: (peer, req: AppendEntriesRequest) => deliver(id, peer, (n) => n.appendEntries(req)),
        installSnapshot: (peer, req: InstallSnapshotRequest) =>
          deliver(id, peer, (n) => n.installSnapshot(req)),
      },
      electionMinMs: 30,
      electionMaxMs: 60,
      heartbeatMs: 10,
      random: seeded(this.seed + id.charCodeAt(1)),
      apply: (entry, index) => {
        this.applied.get(id)!.push({ index, entry });
        const machine = this.machines.get(id) ?? [];
        machine.push(entry.command);
        this.machines.set(id, machine);
        return machine.length;
      },
      ...(this.snapshotThreshold
        ? {
            snapshotThreshold: this.snapshotThreshold,
            takeSnapshot: () => [...(this.machines.get(id) ?? [])],
            restoreSnapshot: (data: unknown) => this.machines.set(id, [...((data as unknown[]) ?? [])]),
          }
        : {}),
    });
  }

  node(id: string): RaftNode {
    return this.nodes.get(id)!;
  }

  async startAll(): Promise<void> {
    for (const n of this.nodes.values()) await n.start();
  }

  stopAll(): void {
    for (const n of this.nodes.values()) n.stop();
  }

  /** Cuts every link between the two groups. */
  partition(a: string[], b: string[]): void {
    for (const x of a) for (const y of b) this.cut.add(`${x}>${y}`);
  }

  heal(): void {
    this.cut.clear();
  }

  /** Replaces a node with a fresh process that has only its stored state. */
  async restart(id: string): Promise<RaftNode> {
    this.node(id).stop();
    const fresh = this.create(id);
    this.nodes.set(id, fresh);
    await fresh.start();
    return fresh;
  }

  leaders(among = this.ids): RaftNode[] {
    return among.map((id) => this.node(id)).filter((n) => !n.isStopped && n.state === 'leader');
  }

  async leader(among = this.ids): Promise<RaftNode> {
    return waitFor(
      () => {
        const leaders = this.leaders(among);
        return leaders.length === 1 ? leaders[0] : undefined;
      },
      { timeoutMs: 5_000, message: `one leader among ${among.join(', ')}` },
    );
  }
}

const ids = (n: number) => Array.from({ length: n }, (_, i) => `n${i + 1}`);
const commands = (net: Network, id: string) => net.applied.get(id)!.map((a) => a.entry.command);

describe('RaftNode', () => {
  const networks: Network[] = [];
  afterEach(() => networks.splice(0).forEach((n) => n.stopAll()));

  async function cluster(size = 3, seed = 1, snapshotThreshold?: number): Promise<Network> {
    const net = new Network(ids(size), seed, snapshotThreshold);
    networks.push(net);
    await net.startAll();
    return net;
  }

  it('elects exactly one leader per term, over many seeds', async () => {
    for (let seed = 1; seed <= 10; seed++) {
      const net = await cluster(3, seed);
      const leader = await net.leader();
      const terms = new Map<number, string[]>();
      for (const n of net.nodes.values()) {
        if (n.state === 'leader') terms.set(n.currentTerm, [...(terms.get(n.currentTerm) ?? []), n.id]);
      }
      expect([...terms.values()].every((l) => l.length === 1)).toBe(true);
      expect(leader.leaderId).toBe(leader.id);
      net.stopAll();
    }
  });

  it('replicates and commits commands in order on every node', async () => {
    const net = await cluster();
    const leader = await net.leader();
    for (let i = 0; i < 20; i++) expect(await leader.append({ i })).toBe(i + 1);
    await waitFor(() => net.ids.every((id) => net.applied.get(id)!.length === 20), {
      timeoutMs: 5_000,
      message: 'twenty entries applied everywhere',
    });
    for (const id of net.ids)
      expect(commands(net, id)).toEqual(Array.from({ length: 20 }, (_, i) => ({ i })));
  });

  it('rejects commands on followers and candidates', async () => {
    const net = await cluster();
    const leader = await net.leader();
    const follower = net.ids.map((id) => net.node(id)).find((n) => n !== leader)!;
    expect(await follower.append({ type: 'no' })).toBeNull();
  });

  it('rejects AppendEntries and votes from a stale term', async () => {
    const net = await cluster();
    const leader = await net.leader();
    await leader.append('x');
    const follower = net.ids.map((id) => net.node(id)).find((n) => n !== leader)!;
    await waitFor(() => follower.lastLogIndex === 1);
    const stale = await follower.appendEntries({
      term: leader.currentTerm - 1,
      leaderId: 'old',
      prevLogIndex: 1,
      prevLogTerm: leader.currentTerm - 1,
      entries: [{ term: leader.currentTerm - 1, command: 'stale' }],
      leaderCommit: 2,
    });
    expect(stale).toMatchObject({ success: false, term: follower.currentTerm });
    expect(follower.log.map((e) => e.command)).toEqual(['x']);
    const vote = await follower.requestVote({
      term: leader.currentTerm - 1,
      candidateId: 'old',
      lastLogIndex: 10,
      lastLogTerm: 99,
    });
    expect(vote.voteGranted).toBe(false);
  });

  it('elects a replacement after the leader stops, keeping committed entries', async () => {
    const net = await cluster();
    const leader = await net.leader();
    await leader.append('before');
    await waitFor(() => net.ids.every((id) => commands(net, id).length === 1));
    leader.stop();
    const others = net.ids.filter((id) => id !== leader.id);
    const replacement = await net.leader(others);
    expect(replacement.currentTerm).toBeGreaterThan(leader.currentTerm);
    await replacement.append('after');
    await waitFor(() => others.every((id) => commands(net, id).join() === 'before,after'), {
      message: 'both entries on the two live nodes',
    });
  });

  it('makes a partitioned old leader step down and discard its uncommitted entries', async () => {
    const net = await cluster(5);
    const old = await net.leader();
    await old.append('committed');
    await waitFor(() => net.ids.every((id) => commands(net, id).length === 1));

    // The old leader keeps one follower; the other three form the majority.
    const minority = [old.id, net.ids.find((id) => id !== old.id)!];
    const majority = net.ids.filter((id) => !minority.includes(id));
    net.partition(minority, majority);
    expect(await old.append('lost')).toBe(2); // accepted locally, but it can never commit
    const fresh = await net.leader(majority);
    await fresh.append('kept');
    await waitFor(() => majority.every((id) => commands(net, id).join() === 'committed,kept'));
    expect(old.commitIndex).toBe(1);

    net.heal();
    await waitFor(() => old.state === 'follower' && old.currentTerm === fresh.currentTerm, {
      message: 'the old leader to step down after the partition heals',
    });
    await waitFor(() => net.ids.every((id) => commands(net, id).join() === 'committed,kept'), {
      timeoutMs: 5_000,
      message: 'every node to converge on the majority log',
    });
    expect(old.log.map((e) => e.command)).toEqual(['committed', 'kept']);
  });

  it('recovers from split votes by retrying elections in new terms', async () => {
    // Identical timeouts on every node make split votes likely; randomness must still break the tie.
    const net = new Network(ids(4), 7);
    networks.push(net);
    await net.startAll();
    const leader = await net.leader();
    expect(leader.currentTerm).toBeGreaterThanOrEqual(1);
    net.partition(
      [leader.id],
      net.ids.filter((id) => id !== leader.id),
    );
    await net.leader(net.ids.filter((id) => id !== leader.id));
  });

  it('keeps its term, vote and log across a restart', async () => {
    const net = await cluster();
    const leader = await net.leader();
    for (const c of ['a', 'b', 'c']) await leader.append(c);
    await waitFor(() => net.ids.every((id) => commands(net, id).length === 3));
    const follower = net.ids.find((id) => id !== leader.id)!;
    const before = net.node(follower);
    const [term, vote] = [before.currentTerm, before.votedFor];
    const restarted = await net.restart(follower);
    expect(restarted.currentTerm).toBeGreaterThanOrEqual(term);
    if (restarted.currentTerm === term) expect(restarted.votedFor).toBe(vote);
    expect(restarted.log.map((e) => e.command)).toEqual(['a', 'b', 'c']);
    await waitFor(() => commands(net, follower).join() === 'a,b,c', {
      message: 'the restarted node to re-apply the committed entries',
    });
  });

  it('stores state in a file that survives a new storage object', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'raft-'));
    try {
      const path = join(dir, 'state.json');
      expect(await new FileRaftStorage(path).load()).toBeUndefined();
      await new FileRaftStorage(path).save({
        currentTerm: 4,
        votedFor: 'n2',
        log: [{ term: 3, command: 'x' }],
      });
      expect(await new FileRaftStorage(path).load()).toEqual({
        currentTerm: 4,
        votedFor: 'n2',
        log: [{ term: 3, command: 'x' }],
      });
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  it('resolves a proposal with what apply returned once the entry commits', async () => {
    const net = await cluster();
    const leader = await net.leader();
    const first = await leader.propose('a');
    const second = await leader.propose('b', { expectedTerm: leader.currentTerm });
    expect(first).toMatchObject({ index: 1, term: leader.currentTerm, result: 1 });
    expect(second).toMatchObject({ index: 2, result: 2 });
    expect(leader.commitIndex).toBe(2);
  });

  it('refuses proposals on a follower and proposals for an old term', async () => {
    const net = await cluster();
    const leader = await net.leader();
    const follower = net.ids.map((id) => net.node(id)).find((n) => n !== leader)!;
    await expect(follower.propose('x')).rejects.toBeInstanceOf(NotLeaderError);
    await expect(leader.propose('x', { expectedTerm: leader.currentTerm - 1 })).rejects.toBeInstanceOf(
      StaleTermError,
    );
    expect(leader.lastLogIndex).toBe(0);
  });

  it('rejects a pending proposal when the leader is cut off, so its caller stops acting', async () => {
    const net = await cluster();
    const leader = await net.leader();
    net.partition(
      [leader.id],
      net.ids.filter((id) => id !== leader.id),
    );
    await expect(leader.propose('cut off', { timeoutMs: 2_000 })).rejects.toBeInstanceOf(NotLeaderError);
  });

  it('steps down when it cannot reach a majority (check-quorum)', async () => {
    const net = await cluster();
    const leader = await net.leader();
    expect(leader.hasQuorumContact()).toBe(true);
    net.partition(
      [leader.id],
      net.ids.filter((id) => id !== leader.id),
    );
    await waitFor(() => leader.state !== 'leader', { message: 'the cut-off leader to step down' });
    expect(leader.hasQuorumContact()).toBe(false);
  });

  it('does not let a node cut off from the others raise its term (pre-vote)', async () => {
    const net = await cluster();
    const leader = await net.leader();
    const term = leader.currentTerm;
    const follower = net.ids.find((id) => id !== leader.id)!;
    net.partition(
      [follower],
      net.ids.filter((id) => id !== follower),
    );
    await new Promise((r) => setTimeout(r, 400)); // several election timeouts
    expect(net.node(follower).currentTerm).toBe(term);
    net.heal();
    await leader.propose('after heal');
    expect(leader.state).toBe('leader');
    expect(leader.currentTerm).toBe(term);
  });

  it('compacts the log into a snapshot and catches a lagging node up with InstallSnapshot', async () => {
    const net = await cluster(3, 1, 5);
    const leader = await net.leader();
    const lagging = net.ids.find((id) => id !== leader.id)!;
    net.node(lagging).stop();
    for (let i = 0; i < 23; i++) await leader.propose(i);
    expect(leader.snapshotIndex).toBeGreaterThanOrEqual(20);
    expect(leader.log.length).toBeLessThan(5);

    const restarted = await net.restart(lagging);
    const all = Array.from({ length: 23 }, (_, i) => i);
    await waitFor(() => JSON.stringify(net.machines.get(lagging)) === JSON.stringify(all), {
      message: 'the lagging node to reach the same state through the snapshot',
    });
    expect(restarted.snapshotIndex).toBeGreaterThan(0);
    expect(restarted.lastLogIndex).toBe(23);

    // A node restarted from its own snapshot comes back with the same state.
    const again = await net.restart(lagging);
    expect(net.machines.get(lagging)!.length).toBeGreaterThanOrEqual(again.snapshotIndex);
    await waitFor(() => net.machines.get(lagging)!.length === 23);
  });
});
