import { afterEach, describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import { AdminClient, ClusterClient, Consumer, Producer, type ConsumerRecord } from '@tributary/client';
import { startCluster, type TestCluster } from '../helpers/cluster.js';

describe('log compaction on a compacted topic', () => {
  let tc: TestCluster | undefined;
  const clients: Array<{ close(): Promise<void> }> = [];

  afterEach(async () => {
    for (const c of clients.splice(0).reverse()) await c.close().catch(() => undefined);
    await tc?.stop();
    tc = undefined;
  });

  async function readAll(bootstrap: string): Promise<ConsumerRecord[]> {
    const client = new ClusterClient({ bootstrap, metadataTimeoutMs: 1_000 });
    clients.push(client);
    const admin = new AdminClient(client);
    const end = await admin.listOffset('profiles', 0, 'latest');
    const consumer = new Consumer(client, { autoOffsetReset: 'earliest', fetchMaxWaitMs: 50 });
    consumer.assign([{ topic: 'profiles', partition: 0 }]);
    const records: ConsumerRecord[] = [];
    await waitFor(
      async () => {
        records.push(...(await consumer.poll(50)));
        return (consumer.position('profiles', 0) ?? 0) >= end;
      },
      { timeoutMs: 20_000, message: 'reading profiles to its high watermark' },
    );
    return records;
  }

  it(
    'serves only the newest value per key, and a returning follower copies the compacted log',
    {
      timeout: 120_000,
    },
    async () => {
      tc = await startCluster({ brokers: 3 });
      const client = new ClusterClient({ bootstrap: tc.bootstrap });
      clients.push(client);
      await new AdminClient(client).createTopic({
        name: 'profiles',
        partitions: 1,
        replicationFactor: 3,
        // Small segments so most of the log is closed and compactable; tombstones go at once.
        config: { 'cleanup.policy': 'compact', 'segment.bytes': 400, 'delete.retention.ms': 0 },
      });
      await tc.waitForTopic('profiles', 1);
      const { leader } = await client.partition('profiles', 0);
      const follower = [...tc.brokers.keys()].find((id) => id !== leader)!;
      await tc.stopBroker(follower); // misses everything, then catches up from the compacted leader

      const producer = new Producer(client, { acks: 'all', lingerMs: 0 });
      clients.push(producer);
      const expected = new Map<string, string | null>();
      for (let round = 0; round < 10; round++) {
        for (const user of ['ana', 'ben', 'cho', 'dev']) {
          const value = `${user}-v${round}`;
          await producer.send({ topic: 'profiles', partition: 0, key: user, value });
          expected.set(user, value);
        }
      }
      await producer.send({ topic: 'profiles', partition: 0, key: 'dev', value: null }); // delete dev
      expected.delete('dev');
      await producer.send({ topic: 'profiles', partition: 0, key: null, value: 'audit: no key' });
      for (let i = 0; i < 6; i++)
        await producer.send({ topic: 'profiles', partition: 0, key: `tail-${i}`, value: 'x' });
      await producer.flush();

      const before = await readAll(tc.bootstrap);
      expect(before.length).toBe(48);
      for (const broker of tc.brokers.values()) await broker.logs.runRetention();
      const after = await readAll(tc.bootstrap);
      expect(after.length).toBeLessThan(before.length);

      // The newest value of every key survives, nothing older, no tombstone, and the null-key record.
      const latest = new Map<string, ConsumerRecord>();
      for (const r of before) if (r.key) latest.set(r.key.toString(), r);
      const keep = new Set([...latest.values()].filter((r) => r.value !== null).map((r) => r.offset));
      const activeStart = tc.broker(leader).logs.get('profiles', 0)!.segmentInfo.at(-1)!.baseOffset;
      for (const r of after) {
        const fromActiveSegment = r.offset >= activeStart;
        if (r.key === null) expect(r.value?.toString()).toBe('audit: no key');
        else if (!fromActiveSegment) expect(keep.has(r.offset)).toBe(true);
      }
      expect(after.some((r) => r.key === null)).toBe(true);
      const byKey = new Map(
        after.filter((r) => r.key).map((r) => [r.key!.toString(), r.value?.toString() ?? null]),
      );
      for (const [user, value] of expected) expect(byKey.get(user)).toBe(value);
      expect(after.map((r) => r.offset)).toEqual([...after.map((r) => r.offset)].sort((a, b) => a - b));

      // The follower comes back and copies the leader's compacted log, gaps included.
      await tc.startBroker(follower);
      const leaderLog = tc.broker(leader).logs.get('profiles', 0)!;
      await waitFor(
        () => tc!.broker(follower).logs.get('profiles', 0)?.logEndOffset === leaderLog.logEndOffset,
        {
          timeoutMs: 30_000,
          message: 'the follower to catch up with the compacted leader',
        },
      );
      await waitFor(
        () => (tc!.broker(leader).replicas.get('profiles', 0)?.currentState.isr.length ?? 0) === 3,
        {
          timeoutMs: 30_000,
          message: 'the follower to rejoin the ISR',
        },
      );
      await tc.stopBroker(leader); // now the follower's copy is what consumers read
      const watcher = new AdminClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
      clients.push(watcher);
      await waitFor(
        async () => {
          const [topic] = await watcher.describeTopics(['profiles']).catch(() => []);
          const l = topic?.partitions[0]?.leader;
          return l !== undefined && l >= 0 && l !== leader;
        },
        { timeoutMs: 30_000, message: 'a new leader' },
      );
      const fromCopy = await readAll(tc.bootstrap);
      expect(fromCopy.map((r) => [r.offset, r.key?.toString(), r.value?.toString()])).toEqual(
        after.map((r) => [r.offset, r.key?.toString(), r.value?.toString()]),
      );
    },
  );
});
