import { afterEach, describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import { AdminClient, ClusterClient, Consumer, Producer } from '@tributary/client';
import { startCluster, TEST_CONTROLLER_MODE, type TestCluster } from '../helpers/cluster.js';

/**
 * A three-voter Raft quorum loses its majority when two of three brokers die, as KRaft's would, so in Raft
 * mode these runs use five brokers, all voters: the partition still loses two of its three replicas while a
 * majority of voters stays up.
 */
const DOUBLE_FAILURE_CLUSTER = TEST_CONTROLLER_MODE === 'raft' ? { brokers: 5, voters: 5 } : { brokers: 3 };

/**
 * The double failure that truncating to the high watermark gets wrong (docs/PLAN.md, "Leader failover"
 * and "Truncating to the high watermark"):
 *
 *  1. Every replica holds the acknowledged records, but followers learn the newest high watermark only on
 *     their next fetch response, so their high watermarks lag their logs.
 *  2. The leader A dies. C takes over and B becomes C's follower under the new leader epoch, so B truncates.
 *  3. Before B fetches again, C dies. B is still in the ISR, so it becomes leader with whatever it kept.
 *
 * Truncating to its own high watermark, B drops acknowledged records and they are gone for good. Asking the
 * new leader where its epoch ends (OffsetsForLeaderEpoch) keeps them.
 */
describe('follower truncation in a double failure', () => {
  let tc: TestCluster | undefined;
  let client: ClusterClient | undefined;
  afterEach(async () => {
    await client?.close();
    client = undefined;
    await tc?.stop();
    tc = undefined;
  });

  async function run(truncation: 'highWatermark' | 'leaderEpoch') {
    tc = await startCluster({
      ...DOUBLE_FAILURE_CLUSTER,
      // Long follower polls make the followers' high watermarks lag; a long lag time keeps B in the ISR.
      replication: { truncation, fetchMaxWaitMs: 30_000, lagTimeMaxMs: 60_000 },
    });
    client = new ClusterClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
    await new AdminClient(client).createTopic({ name: 'df', partitions: 1, replicationFactor: 3 });
    await tc.waitForTopic('df', 1);
    const [a, c, b] = tc.broker(1).metadata.partition('df', 0)!.replicas as [number, number, number];

    const producer = new Producer(client, { acks: 'all' });
    const acked: string[] = [];
    for (let i = 0; i < 20; i++) {
      await producer.send({ topic: 'df', key: 'k', value: `m${i}` });
      acked.push(`m${i}`);
    }
    const replicaB = () => tc!.broker(b).replicas.get('df', 0)!;
    await waitFor(() => replicaB().logEndOffset === acked.length);
    expect(replicaB().highWatermark).toBeLessThan(acked.length);

    // First failure: A dies; C leads and B truncates as C's follower, then holds before fetching again.
    tc.broker(b).fetchers.holdAfterTruncation = true;
    await tc.killBroker(a);
    await waitFor(
      () => replicaB().currentState.leader === c && tc!.broker(b).fetchers.needsTruncation('df:0') === false,
      { timeoutMs: 20_000, message: 'B to follow C and finish truncating' },
    );

    // Second failure: C dies; B, still in the ISR, becomes leader with whatever it kept.
    await tc.killBroker(c);
    await waitFor(() => replicaB().isLeader, { timeoutMs: 20_000, message: 'B to become leader' });
    tc.broker(b).fetchers.holdAfterTruncation = false;

    const reader = new ClusterClient({
      bootstrap: `127.0.0.1:${tc.broker(b).port}`,
      metadataTimeoutMs: 1_000,
    });
    try {
      const end = await waitFor(() => new AdminClient(reader).listOffset('df', 0, 'latest'));
      const consumer = new Consumer(reader, { autoOffsetReset: 'earliest', fetchMaxWaitMs: 100 });
      consumer.assign([{ topic: 'df', partition: 0 }]);
      const kept: string[] = [];
      await waitFor(async () => {
        for (const r of await consumer.poll(100)) kept.push(r.value!.toString());
        return (consumer.position('df', 0) ?? 0) >= end;
      });
      return { acked, kept, lost: acked.filter((v) => !kept.includes(v)) };
    } finally {
      await reader.close();
    }
  }

  it(
    'reproduces the loss with high-watermark truncation (why the plan upgrades it)',
    { timeout: 90_000 },
    async () => {
      const { acked, kept, lost } = await run('highWatermark');
      expect(lost.length).toBeGreaterThan(0);
      expect(kept).toEqual(acked.slice(0, kept.length));
    },
  );

  it('keeps every acknowledged record with leader-epoch truncation', { timeout: 90_000 }, async () => {
    const { acked, kept, lost } = await run('leaderEpoch');
    expect(lost).toEqual([]);
    expect(kept).toEqual(acked);
  });
});
