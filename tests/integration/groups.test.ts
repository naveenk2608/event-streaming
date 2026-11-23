import { Writable } from 'node:stream';
import { afterEach, describe, expect, it } from 'vitest';
import { createLogger, waitFor } from '@tributary/common';
import {
  AdminClient,
  ClusterClient,
  Consumer,
  GroupMembership,
  Producer,
  type ConsumerRecord,
  type GroupOptions,
} from '@tributary/client';
import { run } from '@tributary/cli';
import { ErrorCode, ProtocolError } from '@tributary/protocol';
import { startCluster, type TestCluster } from '../helpers/cluster.js';

const GROUP: Omit<GroupOptions, 'groupId'> = {
  sessionTimeoutMs: 3_000,
  heartbeatIntervalMs: 500,
  rebalanceTimeoutMs: 5_000,
  autoCommitIntervalMs: 500,
};

/** A consumer polling in the background, collecting what it reads. */
class Member {
  readonly records: ConsumerRecord[] = [];
  private running = true;
  private readonly loop: Promise<void>;
  constructor(readonly consumer: Consumer) {
    this.loop = (async () => {
      while (this.running) {
        try {
          this.records.push(...(await consumer.poll(200)));
        } catch {
          // transient errors during failover; poll again
        }
      }
    })();
  }
  get partitions(): number[] {
    return this.consumer
      .assignment()
      .map((tp) => tp.partition)
      .sort((a, b) => a - b);
  }
  get generation(): number {
    return this.consumer.membership?.generation ?? -1;
  }
  async stop(close = true): Promise<void> {
    this.running = false;
    await this.loop;
    if (close) await this.consumer.close();
  }
}

describe('consumer groups', () => {
  let tc: TestCluster | undefined;
  const members: Member[] = [];
  const clients: ClusterClient[] = [];
  afterEach(async () => {
    for (const m of members.splice(0)) await m.stop().catch(() => undefined);
    for (const c of clients.splice(0)) await c.close();
    await tc?.stop();
    tc = undefined;
  });

  const client = (): ClusterClient => {
    const c = new ClusterClient({ bootstrap: tc!.bootstrap, metadataTimeoutMs: 1_000 });
    clients.push(c);
    return c;
  };

  async function setup(topic: string, partitions: number, perPartition: number) {
    tc = await startCluster({ brokers: 3 });
    const c = client();
    await new AdminClient(c).createTopic({ name: topic, partitions, replicationFactor: 3 });
    await tc.waitForTopic(topic, partitions);
    const producer = new Producer(c, { acks: 'all' });
    for (let p = 0; p < partitions; p++) {
      for (let i = 0; i < perPartition; i++)
        await producer.send({ topic, partition: p, value: `p${p}-${i}` });
    }
  }

  function join(topic: string, groupId: string, extra: Partial<GroupOptions> = {}): Member {
    const consumer = new Consumer(client(), { autoOffsetReset: 'earliest', fetchMaxWaitMs: 200 });
    consumer.subscribe([topic], { groupId, ...GROUP, ...extra });
    const m = new Member(consumer);
    members.push(m);
    return m;
  }

  const settled = (group: Member[], perMember: number) =>
    waitFor(
      () => {
        const gens = new Set(group.map((m) => m.generation));
        if (gens.size !== 1 || [...gens][0]! < 1) return false;
        const all = group.flatMap((m) => m.partitions);
        return group.every((m) => m.partitions.length === perMember) && new Set(all).size === all.length;
      },
      { timeoutMs: 20_000, message: `the group to settle with ${perMember} partitions each` },
    );

  it('splits six partitions two each across three consumers, and reads every record', async () => {
    await setup('orders', 6, 10);
    const group = [join('orders', 'billing'), join('orders', 'billing'), join('orders', 'billing')];
    await settled(group, 2);
    expect(group.flatMap((m) => m.partitions).sort()).toEqual([0, 1, 2, 3, 4, 5]);
    await waitFor(() => new Set(group.flatMap((m) => m.records.map((r) => r.value!.toString()))).size === 60);
    // Range assignment gives contiguous pairs.
    expect(group.map((m) => m.partitions.join(',')).sort()).toEqual(['0,1', '2,3', '4,5']);
  });

  it("hands a crashed consumer's partitions to the others within one session timeout plus a rebalance", async () => {
    await setup('orders', 6, 5);
    const group = [join('orders', 'billing'), join('orders', 'billing'), join('orders', 'billing')];
    await settled(group, 2);
    const before = group[0]!.generation;
    const [a, b, victim] = group as [Member, Member, Member];

    const crashedAt = performance.now();
    victim.consumer.abandon(); // no LeaveGroup: the coordinator must notice the silence
    await victim.stop(false);
    members.splice(members.indexOf(victim), 1);

    await settled([a, b], 3);
    const elapsed = performance.now() - crashedAt;
    expect(a.generation).toBeGreaterThan(before);
    expect([...a.partitions, ...b.partitions].sort()).toEqual([0, 1, 2, 3, 4, 5]);
    // Eviction after session.timeout.ms, then the survivors rejoin on their next heartbeat.
    expect(elapsed).toBeLessThan(GROUP.sessionTimeoutMs! + GROUP.heartbeatIntervalMs! * 2 + 2_000);
  });

  it('moves partitions at once when a consumer leaves cleanly', async () => {
    await setup('orders', 4, 1);
    const group = [join('orders', 'clean'), join('orders', 'clean')];
    await settled(group, 2);
    const leaving = group[1]!;
    const start = performance.now();
    await leaving.stop(true); // LeaveGroup
    members.splice(members.indexOf(leaving), 1);
    await settled([group[0]!], 4);
    expect(performance.now() - start).toBeLessThan(GROUP.sessionTimeoutMs!);
  });

  it('rejects a commit from a stale generation', async () => {
    await setup('orders', 2, 3);
    const first = join('orders', 'fenced', { autoCommit: false });
    await settled([first], 2);
    const oldGeneration = first.generation;
    const second = join('orders', 'fenced', { autoCommit: false });
    await settled([first, second], 1);
    expect(first.generation).toBeGreaterThan(oldGeneration);

    const membership = first.consumer.membership!;
    const err = await membership
      .commit([{ topic: 'orders', partition: 0, offset: 1 }], oldGeneration)
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ProtocolError);
    expect((err as ProtocolError).code).toBe(ErrorCode.ILLEGAL_GENERATION);
    // The current generation commits fine.
    await membership.commit([{ topic: 'orders', partition: first.partitions[0]!, offset: 1 }]);
  });

  it('reports lag as the high watermark minus the committed offset', async () => {
    await setup('lag', 2, 10);
    const c = client();
    // A standalone commit (no active members): partition 0 processed up to offset 4, partition 1 none.
    const standalone = new GroupMembership(
      c,
      ['lag'],
      { groupId: 'reports' },
      createLogger({ name: 't', level: 'silent' }),
    );
    await standalone.commit([
      { topic: 'lag', partition: 0, offset: 4 },
      { topic: 'lag', partition: 1, offset: 0 },
    ]);
    const admin = new AdminClient(c);
    const lag = await admin.groupLag('reports');
    expect(lag).toEqual([
      { topic: 'lag', partition: 0, offset: 4, committed: 4, highWatermark: 10, lag: 6 },
      { topic: 'lag', partition: 1, offset: 0, committed: 0, highWatermark: 10, lag: 10 },
    ]);
    for (const row of lag)
      expect(row.lag).toBe((await admin.listOffset('lag', row.partition, 'latest')) - row.committed);

    const chunks: string[] = [];
    const sink = new Writable({
      write(chunk: Buffer, _e, cb) {
        chunks.push(chunk.toString());
        cb();
      },
    });
    const code = await run(['groups', 'lag', 'reports'], {
      stdout: sink,
      stderr: sink,
      env: { TRIB_BOOTSTRAP: tc!.bootstrap },
    });
    expect(code).toBe(0);
    expect(chunks.join('')).toContain('lag\t0\t4\t10\t6');
    expect(chunks.join('')).toContain('Total lag: 16');
  });

  it('trib consume --group commits only what it printed, so the next run carries on from there', async () => {
    await setup('cli', 2, 3);
    const trib = async (args: string[]): Promise<{ code: number; lines: string[] }> => {
      const chunks: string[] = [];
      const sink = new Writable({
        write(chunk: Buffer, _e, cb) {
          chunks.push(chunk.toString());
          cb();
        },
      });
      const code = await run(args, { stdout: sink, stderr: sink, env: { TRIB_BOOTSTRAP: tc!.bootstrap } });
      return {
        code,
        lines: chunks
          .join('')
          .split('\n')
          .filter((l) => l.length > 0),
      };
    };

    // A poll returns more than four records here; only the four printed may be committed.
    const first = await trib([
      'consume',
      'cli',
      '-g',
      'printer',
      '--from',
      'earliest',
      '-n',
      '4',
      '-f',
      'value',
    ]);
    expect(first.code).toBe(0);
    expect(first.lines).toHaveLength(4);
    const second = await trib(['consume', 'cli', '-g', 'printer', '-t', '3000', '-f', 'value']);
    expect(second.code).toBe(0);
    expect([...first.lines, ...second.lines].sort()).toEqual([
      'p0-0',
      'p0-1',
      'p0-2',
      'p1-0',
      'p1-1',
      'p1-2',
    ]);
    expect((await new AdminClient(client()).groupLag('printer')).map((r) => r.lag)).toEqual([0, 0]);

    const mixed = await trib(['consume', 'cli', '-g', 'printer', '-p', '0']);
    expect(mixed.code).toBe(1);
    expect(mixed.lines.join('\n')).toContain('--partition cannot be combined with --group');
  });

  it(
    'resumes from committed offsets after the coordinator (the controller) dies',
    { timeout: 90_000 },
    async () => {
      await setup('orders', 3, 5);
      const consumer = join('orders', 'durable');
      await settled([consumer], 3);
      await waitFor(() => consumer.records.length >= 15);
      await consumer.consumer.commitSync();
      const committedBefore = await new AdminClient(client()).committedOffsets('durable');
      expect(committedBefore.map((o) => o.offset)).toEqual([5, 5, 5]);

      const controller = await tc!.waitForController();
      const genBefore = consumer.generation;
      await tc!.killBroker(controller.brokerId);
      const producer = new Producer(client(), { acks: 'all' });
      for (let p = 0; p < 3; p++) await producer.send({ topic: 'orders', partition: p, value: `after-${p}` });

      // The member finds the new coordinator, rejoins and carries on from its committed offsets. Delivery is
      // at-least-once: a record read before the rejoin whose commit the new coordinator rejected (it does not
      // know the old member) is read again from the committed offset, so wait for each value, not a count.
      const after = () =>
        new Set(consumer.records.map((r) => r.value!.toString()).filter((v) => v.startsWith('after-')));
      await waitFor(() => after().size === 3, {
        timeoutMs: 40_000,
        message: 'records produced after the coordinator died',
      });
      expect(consumer.generation).toBeGreaterThanOrEqual(1);
      expect(consumer.generation === genBefore && consumer.consumer.membership!.memberId === '').toBe(false);
      const values = consumer.records.map((r) => r.value!.toString());
      for (let p = 0; p < 3; p++) expect(values.filter((v) => v === `p${p}-0`)).toHaveLength(1);
    },
  );
});
