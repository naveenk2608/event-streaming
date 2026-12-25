import { afterEach, describe, expect, it } from 'vitest';
import pg from 'pg';
import { waitFor } from '@tributary/common';
import { AdminClient, ClusterClient, Consumer, Producer } from '@tributary/client';
import { MetadataStore, redisKeys } from '@tributary/controller';
import {
  redisClusterEvents,
  startAdminApi,
  type AdminApi,
  type BrokersView,
  type MessageView,
  type PartitionView,
  type TopicView,
} from '@tributary/admin-api';
import { createLogger } from '@tributary/common';
import { startCluster, TEST_CONTROLLER_MODE, type TestCluster } from '../helpers/cluster.js';

// These tests read PostgreSQL and the Redis event channel, which a Raft-mode cluster does not have; in Raft
// mode the admin API runs with TRIB_ADMIN_USE_STORES=false and reads everything through the brokers.
describe.skipIf(TEST_CONTROLLER_MODE === 'raft')('admin API against a live cluster', () => {
  let tc: TestCluster | undefined;
  let api: AdminApi | undefined;
  let pool: pg.Pool | undefined;
  const closers: Array<() => Promise<void>> = [];

  afterEach(async () => {
    for (const close of closers.splice(0).reverse()) await close().catch(() => undefined);
    await api?.close();
    await pool?.end();
    await tc?.stop();
    api = undefined;
    pool = undefined;
    tc = undefined;
  });

  async function start(): Promise<string> {
    tc = await startCluster({ brokers: 3 });
    pool = new pg.Pool({ connectionString: tc.db.url, max: 2 });
    api = await startAdminApi({
      bootstrap: tc.bootstrap,
      host: '127.0.0.1',
      port: 0,
      pollIntervalMs: 60_000, // only cluster events should trigger the snapshots this test waits for
      configSource: new MetadataStore(pool),
      events: redisClusterEvents(
        tc.redis,
        redisKeys(tc.redisPrefix).events,
        createLogger({ name: 'test', level: 'silent' }),
      ),
    });
    const address = api.app.server.address();
    if (!address || typeof address === 'string') throw new Error('admin API did not listen');
    return `http://127.0.0.1:${address.port}`;
  }

  const json = async <T>(url: string): Promise<T> => (await (await fetch(url)).json()) as T;

  it(
    'manages topics, browses messages and reports offsets, groups and lag',
    { timeout: 90_000 },
    async () => {
      const url = await start();
      const created = await fetch(`${url}/topics`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          name: 'orders',
          partitions: 2,
          replicationFactor: 3,
          config: { 'retention.ms': 60000 },
        }),
      });
      expect(created.status).toBe(201);
      await tc!.waitForTopic('orders', 2);
      const again = await fetch(`${url}/topics`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ name: 'orders', partitions: 2 }),
      });
      expect(again.status).toBe(409);

      const topics = await json<TopicView[]>(`${url}/topics`);
      expect(topics).toEqual([
        {
          name: 'orders',
          partitions: 2,
          replicationFactor: 3,
          config: { 'retention.ms': 60000 },
          underReplicated: 0,
          offline: 0,
          placement: [
            expect.objectContaining({ partition: 0, replicas: expect.any(Array) }),
            expect.objectContaining({ partition: 1, replicas: expect.any(Array) }),
          ],
        },
      ]);
      expect(topics[0]!.placement.every((p) => p.replicas.length === 3 && p.isr.length === 3)).toBe(true);

      const client = new ClusterClient({ bootstrap: tc!.bootstrap });
      closers.push(() => client.close());
      const producer = new Producer(client, { acks: 'all' });
      closers.push(() => producer.close());
      for (let i = 0; i < 5; i++)
        await producer.send({ topic: 'orders', partition: 0, value: JSON.stringify({ i }) });
      await producer.send({ topic: 'orders', partition: 0, key: 'k', value: 'plain text' });
      await producer.flush();

      const partitions = await json<PartitionView[]>(`${url}/topics/orders/partitions`);
      expect(partitions.map((p) => [p.partition, p.logStartOffset, p.highWatermark, p.isr.length])).toEqual([
        [0, 0, 6, 3],
        [1, 0, 0, 3],
      ]);

      const messages = await json<MessageView[]>(
        `${url}/topics/orders/messages?partition=0&offset=3&limit=10`,
      );
      expect(messages.map((m) => [m.offset, m.value])).toEqual([
        [3, { encoding: 'json', data: { i: 3 } }],
        [4, { encoding: 'json', data: { i: 4 } }],
        [5, { encoding: 'utf8', data: 'plain text' }],
      ]);
      expect(messages[2]?.key).toEqual({ encoding: 'utf8', data: 'k' });

      // A group that consumed four records of partition 0 and committed.
      const consumer = new Consumer(client, { autoOffsetReset: 'earliest', fetchMaxWaitMs: 50 });
      closers.push(() => consumer.close());
      consumer.subscribe(['orders'], { groupId: 'billing', autoCommit: false });
      const seen: number[] = [];
      await waitFor(
        async () => {
          for (const r of await consumer.poll(50)) if (r.partition === 0) seen.push(r.offset);
          return seen.length >= 6;
        },
        { timeoutMs: 20_000, message: 'the group to read partition 0' },
      );
      consumer.seek('orders', 0, 4);
      await consumer.commitSync();

      const groups = await json<{ groupId: string; state: string; members: unknown[] }[]>(`${url}/groups`);
      expect(groups.map((g) => [g.groupId, g.state, g.members.length])).toEqual([['billing', 'Stable', 1]]);
      const lag = await json<{ partition: number; lag: number }[]>(`${url}/groups/billing/lag`);
      expect(lag.find((l) => l.partition === 0)?.lag).toBe(2);
      const metrics = await (await fetch(`${url}/metrics`)).text();
      expect(metrics).toContain('trib_consumer_group_lag{group="billing",topic="orders",partition="0"} 2');

      expect((await fetch(`${url}/topics/orders`, { method: 'DELETE' })).status).toBe(204);
      await waitFor(async () => (await json<TopicView[]>(`${url}/topics`)).length === 0, {
        timeoutMs: 10_000,
        message: 'the deleted topic to disappear',
      });
    },
  );

  it(
    'shows a stopped broker as down within seconds, on /brokers and the event stream, and clears on restart',
    {
      timeout: 90_000,
    },
    async () => {
      const url = await start();
      await new AdminClient({ bootstrap: tc!.bootstrap })
        .createTopic({ name: 'health', partitions: 3, replicationFactor: 3 })
        .catch(() => undefined);
      await tc!.waitForTopic('health', 3);

      // Every snapshot pushed by cluster events, in order.
      const snapshots: { cluster: BrokersView & { underReplicated: number } }[] = [];
      const abort = new AbortController();
      closers.push(async () => abort.abort());
      const res = await fetch(`${url}/events`, { signal: abort.signal });
      void (async () => {
        const reader = res.body!.getReader();
        let buffered = '';
        for (;;) {
          const { value, done } = await reader.read().catch(() => ({ value: undefined, done: true }));
          if (done) return;
          buffered += new TextDecoder().decode(value);
          let end: number;
          while ((end = buffered.indexOf('\n\n')) >= 0) {
            const event = buffered.slice(0, end);
            buffered = buffered.slice(end + 2);
            const data = event.split('\n').find((l) => l.startsWith('data: '));
            if (event.startsWith('event: snapshot') && data) snapshots.push(JSON.parse(data.slice(6)));
          }
        }
      })();
      await waitFor(() => snapshots.length > 0, { message: 'the first snapshot' });

      const victim = [...tc!.brokers.keys()].find((id) => !tc!.broker(id).controller.isActive)!;
      const stoppedAt = Date.now();
      await tc!.stopBroker(victim);
      const down = (b: BrokersView) => b.brokers.find((x) => x.brokerId === victim)?.live === false;
      await waitFor(async () => down(await json<BrokersView>(`${url}/brokers`)), {
        timeoutMs: 10_000,
        message: `broker ${victim} to show as down`,
      });
      await waitFor(() => snapshots.some((s) => down(s.cluster) && s.cluster.underReplicated === 3), {
        timeoutMs: 15_000,
        message: 'the event stream to push the broker loss and under-replicated partitions',
      });
      expect(Date.now() - stoppedAt).toBeLessThan(15_000);

      const before = snapshots.length;
      await tc!.restartBroker(victim);
      await waitFor(
        () =>
          snapshots
            .slice(before)
            .some(
              (s) => !down(s.cluster) && s.cluster.underReplicated === 0 && s.cluster.brokers.length === 3,
            ),
        { timeoutMs: 30_000, message: 'the event stream to show the cluster healthy again' },
      );
    },
  );
});
