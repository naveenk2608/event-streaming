import { afterEach, describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import { AdminClient, ClusterClient, Consumer, Producer } from '@tributary/client';
import { ErrorCode, ProtocolError } from '@tributary/protocol';
import { startCluster, TEST_CONTROLLER_MODE, type TestCluster } from '../helpers/cluster.js';

/**
 * A three-voter Raft quorum loses its majority when two of three brokers die, as KRaft's would, so in Raft
 * mode these runs use five brokers, all voters: the partition still loses two of its three replicas while a
 * majority of voters stays up.
 */
const DOUBLE_FAILURE_CLUSTER = TEST_CONTROLLER_MODE === 'raft' ? { brokers: 5, voters: 5 } : { brokers: 3 };

/** Reads a replica's whole log as raw bytes, straight from storage. */
async function replicaBytes(
  tc: TestCluster,
  brokerId: number,
  topic: string,
  partition: number,
): Promise<Buffer> {
  const log = tc.broker(brokerId).replicas.get(topic, partition)!.log;
  const parts: Buffer[] = [];
  let offset = log.logStartOffset;
  while (offset < log.logEndOffset) {
    const { records } = await log.read(offset, { maxBytes: 1 << 20 });
    if (records.length === 0) break;
    parts.push(records);
    let pos = 0;
    while (pos < records.length) {
      const base = Number(records.readBigInt64BE(pos));
      const lastDelta = records.readInt32BE(pos + 22);
      offset = base + lastDelta + 1;
      pos += 12 + records.readInt32BE(pos + 8);
    }
  }
  return Buffer.concat(parts);
}

describe('replication and failover', () => {
  let tc: TestCluster | undefined;
  let client: ClusterClient | undefined;
  afterEach(async () => {
    await client?.close();
    client = undefined;
    await tc?.stop();
    tc = undefined;
  });

  it('copies every acks=all write to all in-sync replicas byte for byte', async () => {
    tc = await startCluster({ brokers: 3 });
    client = new ClusterClient({ bootstrap: tc.bootstrap });
    await new AdminClient(client).createTopic({ name: 'copies', partitions: 2, replicationFactor: 3 });
    await tc.waitForTopic('copies', 2);
    const producer = new Producer(client, { acks: 'all' });
    for (let i = 0; i < 50; i++) await producer.send({ topic: 'copies', key: `k${i % 5}`, value: `v${i}` });

    for (const partition of [0, 1]) {
      const leader = tc.broker(1).metadata.partition('copies', partition)!.leader;
      const expected = await replicaBytes(tc, leader, 'copies', partition);
      await waitFor(async () => {
        for (const id of [1, 2, 3]) {
          if (!(await replicaBytes(tc!, id, 'copies', partition)).equals(expected)) return false;
        }
        return true;
      });
      const p = tc.broker(leader).replicas.get('copies', partition)!;
      expect(p.highWatermark).toBe(p.logEndOffset);
      expect(p.currentState.isr).toHaveLength(3);
    }
  });

  it('shrinks the ISR while a follower is paused and grows it again when the follower resumes', async () => {
    tc = await startCluster({ brokers: 3, replication: { lagTimeMaxMs: 1_000 } });
    client = new ClusterClient({ bootstrap: tc.bootstrap });
    await new AdminClient(client).createTopic({ name: 'isr', partitions: 1, replicationFactor: 3 });
    await tc.waitForTopic('isr', 1);
    const leaderId = tc.broker(1).metadata.partition('isr', 0)!.leader;
    const followerId = [1, 2, 3].find((id) => id !== leaderId)!;
    const leaderPartition = () => tc!.broker(leaderId).replicas.get('isr', 0)!;
    const producer = new Producer(client, { acks: 'all' });
    await producer.send({ topic: 'isr', value: 'before' });
    await waitFor(() => leaderPartition().currentState.isr.length === 3);

    tc.broker(followerId).fetchers.pause();
    await waitFor(() => !leaderPartition().currentState.isr.includes(followerId), {
      timeoutMs: 15_000,
      message: 'the paused follower to leave the ISR',
    });
    // The controller published the smaller ISR to every broker.
    await waitFor(() => !tc!.broker(followerId).metadata.partition('isr', 0)!.isr.includes(followerId));
    // Writes still succeed with two in-sync replicas (min.insync.replicas = 2).
    for (let i = 0; i < 10; i++) await producer.send({ topic: 'isr', value: `while-paused-${i}` });

    tc.broker(followerId).fetchers.resume();
    await waitFor(() => leaderPartition().currentState.isr.includes(followerId), {
      timeoutMs: 15_000,
      message: 'the resumed follower to rejoin the ISR',
    });
    expect(tc.broker(followerId).replicas.get('isr', 0)!.logEndOffset).toBe(leaderPartition().logEndOffset);
  });

  it(
    'fails acks=all writes with NOT_ENOUGH_REPLICAS when two of three brokers are down',
    { timeout: 60_000 },
    async () => {
      tc = await startCluster(DOUBLE_FAILURE_CLUSTER);
      client = new ClusterClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
      await new AdminClient(client).createTopic({ name: 'safe', partitions: 1, replicationFactor: 3 });
      await tc.waitForTopic('safe', 1);
      const { leader: leaderId, replicas } = tc.broker(1).metadata.partition('safe', 0)!;
      await new Producer(client, { acks: 'all' }).send({ topic: 'safe', value: 'ok' });

      for (const id of replicas.filter((x) => x !== leaderId)) await tc.killBroker(id);
      const survivor = tc.broker(leaderId);
      await waitFor(() => survivor.replicas.get('safe', 0)!.currentState.isr.join() === String(leaderId), {
        timeoutMs: 20_000,
        message: 'the ISR to shrink to the surviving leader',
      });

      const err = await new Producer(client, { acks: 'all', deliveryTimeoutMs: 1_500 })
        .send({ topic: 'safe', value: 'unsafe' })
        .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(ProtocolError);
      expect((err as ProtocolError).code).toBe(ErrorCode.NOT_ENOUGH_REPLICAS);
      // Reads keep working, and acks=1 still writes.
      expect((await new Producer(client, { acks: 1 }).send({ topic: 'safe', value: 'acks1' })).offset).toBe(
        1,
      );
    },
  );

  it(
    'elects a new leader from the ISR without losing acknowledged records, and the old leader rejoins',
    {
      timeout: 60_000,
    },
    async () => {
      tc = await startCluster({ brokers: 3 });
      client = new ClusterClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
      await new AdminClient(client).createTopic({ name: 'failover', partitions: 1, replicationFactor: 3 });
      await tc.waitForTopic('failover', 1);
      const producer = new Producer(client, { acks: 'all' });
      for (let i = 0; i < 100; i++) await producer.send({ topic: 'failover', key: 'k', value: `v${i}` });
      const old = tc.broker(1).metadata.partition('failover', 0)!;

      await tc.killBroker(old.leader);
      const survivors = [...tc.brokers.values()];
      const next = await waitFor(
        () => {
          const p = survivors[0]!.metadata.partition('failover', 0)!;
          return p.leader !== old.leader && p.leader >= 0 ? p : undefined;
        },
        { timeoutMs: 20_000, message: 'a new leader' },
      );
      expect(next.leaderEpoch).toBe(old.leaderEpoch + 1);
      expect(next.isr).not.toContain(old.leader);

      for (let i = 100; i < 150; i++) await producer.send({ topic: 'failover', key: 'k', value: `v${i}` });
      const consumer = new Consumer(client, { autoOffsetReset: 'earliest' });
      consumer.assign([{ topic: 'failover', partition: 0 }]);
      const seen: string[] = [];
      await waitFor(async () => {
        for (const r of await consumer.poll(200)) seen.push(r.value!.toString());
        return seen.length >= 150;
      });
      expect(seen).toEqual(Array.from({ length: 150 }, (_, i) => `v${i}`));

      await tc.restartBroker(old.leader);
      const leaderPartition = () => tc!.broker(next.leader).replicas.get('failover', 0)!;
      await waitFor(() => leaderPartition().currentState.isr.includes(old.leader), {
        timeoutMs: 20_000,
        message: 'the old leader to rejoin the ISR',
      });
      const expected = await replicaBytes(tc, next.leader, 'failover', 0);
      await waitFor(async () => (await replicaBytes(tc!, old.leader, 'failover', 0)).equals(expected));
    },
  );

  it(
    'treats a broker that restarts within one heartbeat TTL as failed, then rejoined',
    { timeout: 60_000 },
    async () => {
      // A long heartbeat TTL means the controller never sees the broker's key expire across the restart.
      tc = await startCluster({ brokers: 3, heartbeatTtlMs: 20_000 });
      client = new ClusterClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
      await new AdminClient(client).createTopic({ name: 'bounce', partitions: 3, replicationFactor: 3 });
      await tc.waitForTopic('bounce', 3);
      await new Producer(client, { acks: 'all' }).send({ topic: 'bounce', partition: 0, value: 'x' });
      const controller = await tc.waitForController();
      const victim = [1, 2, 3].find((id) => id !== controller.brokerId)!;
      const led = [0, 1, 2].filter((p) => controller.metadata.partition('bounce', p)!.leader === victim);
      const epochsBefore = [0, 1, 2].map((p) => controller.metadata.partition('bounce', p)!.leaderEpoch);

      await tc.killBroker(victim);
      await tc.startBroker(victim);
      // Leadership moved off the restarted broker and it hosts its replicas again as a follower.
      await waitFor(() => led.every((p) => controller.metadata.partition('bounce', p)!.leader !== victim), {
        timeoutMs: 15_000,
        message: 'leadership to move off the restarted broker',
      });
      for (const p of led)
        expect(controller.metadata.partition('bounce', p)!.leaderEpoch).toBeGreaterThan(epochsBefore[p]!);
      await tc.waitForTopic('bounce', 3);
      await waitFor(
        () => [0, 1, 2].every((p) => controller.metadata.partition('bounce', p)!.isr.includes(victim)),
        {
          timeoutMs: 20_000,
          message: 'the restarted broker to rejoin every ISR',
        },
      );
    },
  );
});
