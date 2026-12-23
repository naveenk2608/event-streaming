import { afterEach, describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import { AdminClient, ClusterClient, Consumer, Producer } from '@tributary/client';
import { DEFAULT_CONTROLLER_TIMINGS, StaleControllerEpochError } from '@tributary/controller';
import {
  ApiKey,
  createTopicsResponseSchema,
  decodeJson,
  encodeJson,
  ErrorCode,
  updateMetadataResponseSchema,
} from '@tributary/protocol';
import { startCluster, TEST_CONTROLLER_MODE, type TestCluster } from '../helpers/cluster.js';

describe('cluster and controller', () => {
  let tc: TestCluster | undefined;
  let client: ClusterClient | undefined;
  afterEach(async () => {
    await client?.close();
    client = undefined;
    await tc?.stop();
    tc = undefined;
  });

  it('forms a three-broker cluster and spreads partitions evenly', async () => {
    tc = await startCluster({ brokers: 3 });
    const controller = await tc.waitForController();
    expect([...tc.brokers.values()].filter((b) => b.controller.isActive)).toEqual([controller]);

    client = new ClusterClient({ bootstrap: tc.bootstrap });
    const admin = new AdminClient(client);
    await admin.createTopic({ name: 'orders', partitions: 6, replicationFactor: 3 });
    await admin.createTopic({ name: 'audit', partitions: 3, replicationFactor: 2 });
    await tc.waitForTopic('orders', 6);
    await tc.waitForTopic('audit', 3);

    const [orders] = await admin.describeTopics(['orders']);
    const leaders = new Map<number, number>();
    const replicas = new Map<number, number>();
    for (const p of orders!.partitions) {
      leaders.set(p.leader, (leaders.get(p.leader) ?? 0) + 1);
      for (const r of p.replicas) replicas.set(r, (replicas.get(r) ?? 0) + 1);
      expect(new Set(p.replicas).size).toBe(3);
      expect(p.leader).toBe(p.replicas[0]);
      expect(p.isr).toEqual(p.replicas);
    }
    expect([...leaders.entries()].sort()).toEqual([
      [1, 2],
      [2, 2],
      [3, 2],
    ]);
    expect([...replicas.values()]).toEqual([6, 6, 6]);

    const [audit] = await admin.describeTopics(['audit']);
    const auditLeaders = audit!.partitions.map((p) => p.leader).sort();
    expect(auditLeaders).toEqual([1, 2, 3]);

    // Every broker answers Metadata with the same view, and each hosts exactly its replicas.
    for (const b of tc.brokers.values()) {
      expect(b.metadata.topic('orders')?.partitions.map((p) => p.leader)).toEqual(
        orders!.partitions.map((p) => p.leader),
      );
      const hosted = b.replicas.all().filter((p) => p.topic === 'orders');
      expect(hosted).toHaveLength(6);
      expect(hosted.filter((p) => p.isLeader)).toHaveLength(2);
    }

    // Clients route to each partition's leader.
    const producer = new Producer(client, { acks: 1 });
    for (let p = 0; p < 6; p++) await producer.send({ topic: 'orders', partition: p, value: `p${p}` });
    const consumer = new Consumer(client, { autoOffsetReset: 'earliest' });
    consumer.assign(Array.from({ length: 6 }, (_, partition) => ({ topic: 'orders', partition })));
    // Records become visible as the high watermark advances, so they may arrive over several polls.
    const got: Awaited<ReturnType<typeof consumer.poll>> = [];
    await waitFor(async () => {
      got.push(...(await consumer.poll(200)));
      return got.length >= 6;
    });
    expect(got.map((r) => r.value?.toString()).sort()).toEqual(['p0', 'p1', 'p2', 'p3', 'p4', 'p5']);
  });

  it('answers NOT_CONTROLLER on non-controller brokers, and the admin client finds the controller', async () => {
    tc = await startCluster({ brokers: 3 });
    const controller = await tc.waitForController();
    const other = [...tc.brokers.values()].find((b) => b !== controller)!;
    client = new ClusterClient({ bootstrap: `127.0.0.1:${other.port}` });
    const body = await client.send(
      other.brokerId,
      ApiKey.CreateTopics,
      encodeJson({ topics: [{ name: 'x', partitions: 1, replicationFactor: 1 }] }),
    );
    expect(decodeJson(createTopicsResponseSchema, body, 'r').errorCode).toBe(ErrorCode.NOT_CONTROLLER);
    await new AdminClient(client).createTopic({ name: 'x', partitions: 1, replicationFactor: 1 });
    expect(controller.metadata.topic('x')).toBeDefined();
  });

  it(
    'elects a new controller within the lease period after the controller is killed',
    { timeout: 120_000 },
    async () => {
      tc = await startCluster({
        brokers: 3,
        controller: DEFAULT_CONTROLLER_TIMINGS,
        heartbeatIntervalMs: 2_000,
        heartbeatTtlMs: 6_000,
      });
      const old = await tc.waitForController(60_000);
      const oldEpoch = old.controller.controllerEpoch;
      const killedAt = performance.now();
      await tc.killBroker(old.brokerId);

      const next = await waitFor(() => tc!.activeController(), { timeoutMs: 30_000, intervalMs: 10 });
      const elapsed = performance.now() - killedAt;
      expect(next.brokerId).not.toBe(old.brokerId);
      expect(next.controller.controllerEpoch).toBe(oldEpoch + 1);
      expect(elapsed).toBeLessThanOrEqual(DEFAULT_CONTROLLER_TIMINGS.leaseMs + 500);

      // The survivors agree on the new controller and see the dead broker gone.
      await tc.waitForController(30_000);
      for (const b of tc.brokers.values())
        expect(b.metadata.brokers().map((x) => x.brokerId)).not.toContain(old.brokerId);
    },
  );

  // Lease mode only: the PostgreSQL epoch fence. tests/integration/controller-quorum.test.ts covers Raft mode.
  it.skipIf(TEST_CONTROLLER_MODE === 'raft')(
    'rejects the requests of a paused-then-resumed old controller',
    { timeout: 60_000 },
    async () => {
      tc = await startCluster({ brokers: 3 });
      const old = await tc.waitForController();
      const oldEpoch = old.controller.controllerEpoch;

      // Pause the controller right after it passes its lease check, the way a GC pause or a sleeping laptop
      // would, and keep it from renewing the lease meanwhile.
      let resume: () => void = () => {};
      const paused = new Promise<void>((r) => (resume = r));
      let reachedPause = false;
      old.controller.testHooks.beforeAction = async (action) => {
        if (action !== 'createTopic') return;
        reachedPause = true;
        await paused;
      };
      const renewer = old.controller as unknown as { renewTimer?: NodeJS.Timeout };
      clearInterval(renewer.renewTimer);
      const stalled = old.controller.createTopics([
        { name: 'from-the-past', partitions: 1, replicationFactor: 1, config: {} },
      ]);
      await waitFor(() => reachedPause);

      // The lease expires, another broker takes over with a higher epoch and tells everyone.
      const next = await waitFor(
        () => [...tc!.brokers.values()].find((b) => b !== old && b.controller.isActive),
        {
          timeoutMs: 20_000,
        },
      );
      expect(next.controller.controllerEpoch).toBeGreaterThan(oldEpoch);
      await waitFor(() =>
        [...tc!.brokers.values()].every(
          (b) => b.metadata.controllerEpoch === next.controller.controllerEpoch,
        ),
      );

      // First line of defense: brokers reject the old epoch.
      const codes = await old.controller.pushMetadata();
      expect([...codes.values()]).toEqual([
        ErrorCode.STALE_CONTROLLER_EPOCH,
        ErrorCode.STALE_CONTROLLER_EPOCH,
        ErrorCode.STALE_CONTROLLER_EPOCH,
      ]);
      // Second line of defense: PostgreSQL rejects every transaction under the old epoch.
      await expect(
        old.store.withControllerEpoch(oldEpoch, async () => 'should not run'),
      ).rejects.toBeInstanceOf(StaleControllerEpochError);

      // The paused action resumes and fails without changing anything; the old controller steps down.
      resume();
      const result = await stalled;
      expect(result.errorCode).toBe(ErrorCode.NOT_CONTROLLER);
      expect(old.controller.isActive).toBe(false);
      const state = await next.store.loadState();
      expect(state.topics.map((t) => t.name)).not.toContain('from-the-past');
      expect(tc.activeController()).toBe(next);
    },
  );

  it('rejects UpdateMetadata from an older controller epoch', async () => {
    tc = await startCluster({ brokers: 2 });
    const controller = await tc.waitForController();
    client = new ClusterClient({ bootstrap: tc.bootstrap });
    const body = await client.send(
      controller.brokerId,
      ApiKey.UpdateMetadata,
      encodeJson({
        controllerId: 99,
        controllerEpoch: controller.controller.controllerEpoch - 1,
        brokers: [],
        topics: [],
      }),
    );
    expect(decodeJson(updateMetadataResponseSchema, body, 'r').errorCode).toBe(
      ErrorCode.STALE_CONTROLLER_EPOCH,
    );
    expect(controller.metadata.brokers()).toHaveLength(2);
  });

  it('refreshes metadata and retries when a request reaches a broker that is not the leader', async () => {
    tc = await startCluster({ brokers: 3 });
    await tc.waitForController();
    client = new ClusterClient({ bootstrap: tc.bootstrap });
    const admin = new AdminClient(client);
    await admin.createTopic({ name: 'moved', partitions: 1, replicationFactor: 1 });
    await tc.waitForTopic('moved', 1);
    const meta = await client.refreshMetadata();
    const partition = meta.topics.find((t) => t.name === 'moved')!.partitions[0]!;
    // Corrupt the client's cached metadata so it believes another broker leads the partition.
    partition.leader = [1, 2, 3].find((id) => id !== partition.leader)!;
    const producer = new Producer(client, { acks: 1 });
    const result = await producer.send({ topic: 'moved', value: 'routed' });
    expect(result.offset).toBe(0);
    const fresh = await client.metadata();
    expect(fresh.topics.find((t) => t.name === 'moved')!.partitions[0]!.leader).not.toBe(partition.leader);
  });

  it('hands a restarted broker its partitions again', { timeout: 60_000 }, async () => {
    tc = await startCluster({ brokers: 3 });
    const controller = await tc.waitForController();
    client = new ClusterClient({ bootstrap: tc.bootstrap });
    await new AdminClient(client).createTopic({ name: 'back', partitions: 3, replicationFactor: 3 });
    await tc.waitForTopic('back', 3);
    const victim = [...tc.brokers.values()].find((b) => b !== controller)!.brokerId;
    await tc.stopBroker(victim);
    await waitFor(() => controller.metadata.brokers().length === 2);
    await tc.restartBroker(victim);
    await tc.waitForController();
    await tc.waitForTopic('back', 3);
    expect(
      tc
        .broker(victim)
        .replicas.all()
        .filter((p) => p.topic === 'back'),
    ).toHaveLength(3);
  });
});
