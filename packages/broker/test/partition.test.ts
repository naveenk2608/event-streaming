import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { encodeRecordBatchSync } from '@tributary/protocol';
import { PartitionLog } from '@tributary/storage';
import { Partition, type PartitionState } from '../src/partition.js';

const batch = (n = 1) =>
  encodeRecordBatchSync(Array.from({ length: n }, (_, i) => ({ key: null, value: Buffer.from(`v${i}`) })));

describe('Partition (leader side)', () => {
  let dir: string;
  let log: PartitionLog;
  let now = 0;
  let proposals: number[][];
  let hwEvents: number;

  const make = (state: Partial<PartitionState> = {}, minInsyncReplicas = 2) =>
    new Partition(
      'orders',
      0,
      log,
      1,
      { leader: 1, leaderEpoch: 0, replicas: [1, 2, 3], isr: [1, 2, 3], partitionEpoch: 0, ...state },
      {
        replicaLagTimeMaxMs: 10_000,
        minInsyncReplicas,
        now: () => now,
        proposeIsr: async (_p, isr) => {
          proposals.push(isr);
        },
        hooks: { onAppend: () => {}, onHighWatermark: () => (hwEvents += 1), onLeadershipChange: () => {} },
      },
    );

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'trib-partition-'));
    log = await PartitionLog.open(dir);
    now = 1_000;
    proposals = [];
    hwEvents = 0;
  });
  afterEach(async () => {
    await log.close();
    await rm(dir, { recursive: true, force: true });
  });

  it('keeps the high watermark at the smallest log end offset across the ISR', async () => {
    const p = make();
    await p.appendAsLeader(batch(5));
    expect(p.highWatermark).toBe(0); // followers have not fetched yet
    p.recordFollowerFetch(2, 5);
    expect(p.highWatermark).toBe(0); // follower 3 still unheard
    p.recordFollowerFetch(3, 3);
    expect(p.highWatermark).toBe(3);
    p.recordFollowerFetch(3, 5);
    expect(p.highWatermark).toBe(5);
    expect(hwEvents).toBe(2);
  });

  it('equals the log end offset when it is the only in-sync replica', async () => {
    const p = make({ replicas: [1], isr: [1] });
    await p.appendAsLeader(batch(4));
    expect(p.highWatermark).toBe(4);
  });

  it('proposes dropping a follower that has not caught up within replica.lag.time.max.ms', async () => {
    const p = make();
    await p.appendAsLeader(batch(2));
    p.recordFollowerFetch(2, 2);
    p.recordFollowerFetch(3, 2);
    await p.appendAsLeader(batch(2));
    now += 6_000;
    p.recordFollowerFetch(2, 4); // follower 2 keeps up, follower 3 goes quiet
    now += 5_000;
    expect(p.outOfSyncReplicas()).toEqual([3]);
    p.maybeShrinkIsr();
    expect(proposals).toEqual([[1, 2]]);
  });

  it('counts a follower as caught up when it reaches the log end of its previous fetch', async () => {
    const p = make();
    await p.appendAsLeader(batch(10)); // log end 10 at t=1000
    p.recordFollowerFetch(3, 10);
    now = 4_000;
    p.recordFollowerFetch(2, 5); // behind; the leader's end at this fetch is 10
    now = 5_000;
    await p.appendAsLeader(batch(1)); // the leader keeps moving: follower 2 never equals the current end
    p.recordFollowerFetch(2, 10); // but it reached 10, the end at its previous fetch (t=4000)
    now = 13_000; // 9 s after that previous fetch, 12 s after the followers were reset
    expect(p.outOfSyncReplicas()).not.toContain(2);
    expect(p.outOfSyncReplicas()).toContain(3); // follower 3 has not fetched since t=1000
  });

  it('proposes adding a follower back once it reaches the high watermark', async () => {
    const p = make({ isr: [1, 2] });
    await p.appendAsLeader(batch(3));
    p.recordFollowerFetch(2, 3);
    expect(p.highWatermark).toBe(3);
    p.recordFollowerFetch(3, 1);
    expect(proposals).toEqual([]);
    p.recordFollowerFetch(3, 3);
    expect(proposals).toEqual([[1, 2, 3]]);
  });

  it('caps min.insync.replicas at the replication factor (ADR 0004)', () => {
    expect(make({ replicas: [1], isr: [1] }).hasEnoughInsyncReplicas()).toBe(true);
    expect(make({ isr: [1] }).hasEnoughInsyncReplicas()).toBe(false);
    expect(make({ isr: [1, 2] }).hasEnoughInsyncReplicas()).toBe(true);
    expect(make({ isr: [1, 2] }, 3).hasEnoughInsyncReplicas()).toBe(false);
  });

  it('forgets follower positions and stops leading when leadership moves', async () => {
    const p = make();
    await p.appendAsLeader(batch(2));
    p.recordFollowerFetch(2, 2);
    p.updateState({ leader: 2, leaderEpoch: 1, replicas: [1, 2, 3], isr: [1, 2, 3], partitionEpoch: 1 });
    expect(p.isLeader).toBe(false);
    p.recordFollowerFetch(3, 2); // ignored as follower
    p.updateFollowerHighWatermark(1);
    expect(p.highWatermark).toBe(1);
  });
});
