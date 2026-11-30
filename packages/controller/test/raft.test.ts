import { waitFor } from '@tributary/common';
import {
  RaftNode,
  type AppendEntriesRequest,
  type AppendEntriesResponse,
  type RequestVoteRequest,
  type RequestVoteResponse,
} from '@tributary/controller';
import { afterEach, describe, expect, it } from 'vitest';

function cluster(size = 3): { nodes: RaftNode[]; stop: () => void } {
  const nodes: RaftNode[] = [];
  const byId = new Map<string, RaftNode>();
  const transport = {
    async requestVote(peer: string, request: RequestVoteRequest): Promise<RequestVoteResponse> {
      return byId.get(peer)!.requestVote(request);
    },
    async appendEntries(peer: string, request: AppendEntriesRequest): Promise<AppendEntriesResponse> {
      return byId.get(peer)!.appendEntries(request);
    },
  };
  for (let i = 0; i < size; i += 1) {
    const ids = Array.from({ length: size }, (_, n) => `n${n}`);
    const id = ids[i];
    nodes.push(
      new RaftNode({
        id,
        peers: ids.filter((peer) => peer !== id),
        transport,
        electionMinMs: 20,
        electionMaxMs: 40,
        heartbeatMs: 10,
      }),
    );
  }
  for (const node of nodes) byId.set(node.id, node);
  for (const node of nodes) node.start();
  return { nodes, stop: () => nodes.forEach((node) => node.stop()) };
}

describe('RaftNode', () => {
  const clusters: Array<() => void> = [];
  afterEach(() => clusters.splice(0).forEach((stop) => stop()));

  it('elects one leader and commits a replicated entry', async () => {
    const { nodes, stop } = cluster();
    clusters.push(stop);
    const leader = await waitFor(() => nodes.find((node) => node.state === 'leader'), {
      timeoutMs: 2_000,
      message: 'one Raft node to become leader',
    });
    expect(nodes.filter((node) => node.state === 'leader')).toHaveLength(1);
    expect(leader.append({ type: 'create-topic', name: 'orders' })).toBe(true);
    await waitFor(() => nodes.filter((node) => node.commitIndex === 1).length === 3, {
      timeoutMs: 2_000,
      message: 'the entry to commit on all three nodes',
    });
  });

  it('elects a replacement after the leader stops', async () => {
    const { nodes, stop } = cluster();
    clusters.push(stop);
    const leader = await waitFor(() => nodes.find((node) => node.state === 'leader'), {
      timeoutMs: 2_000,
      message: 'an initial Raft leader',
    });
    leader.stop();
    const replacement = await waitFor(
      () => nodes.find((node) => node.id !== leader.id && node.state === 'leader'),
      { timeoutMs: 2_000, message: 'a replacement Raft leader' },
    );
    expect(replacement.id).not.toBe(leader.id);
  });

  it('rejects commands on followers', () => {
    const { nodes, stop } = cluster();
    clusters.push(stop);
    const follower = nodes.find((node) => node.state !== 'leader');
    expect(follower).toBeDefined();
    expect(follower!.append({ type: 'no' })).toBe(false);
  });
});
