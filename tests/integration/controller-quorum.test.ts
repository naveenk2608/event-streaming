import { afterEach, describe, expect, it } from 'vitest';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createLogger, waitFor } from '@tributary/common';
import { AdminClient, ClusterClient, Consumer, GroupMembership, Producer } from '@tributary/client';
import { CONTROLLER_QUORUM_FILE, type Broker } from '@tributary/broker';
import { StaleControllerEpochError, type RaftHardState } from '@tributary/controller';
import {
  ApiKey,
  decodeJson,
  encodeJson,
  ErrorCode,
  initProducerIdResponseSchema,
  raftAppendResponseSchema,
  raftVoteResponseSchema,
} from '@tributary/protocol';
import { startCluster, type TestCluster } from '../helpers/cluster.js';

/** Phase 9 (docs/PLAN.md): the controller runs on an embedded Raft quorum, with no PostgreSQL or Redis. */
describe('Raft controller quorum', () => {
  let tc: TestCluster | undefined;
  let client: ClusterClient | undefined;
  afterEach(async () => {
    await client?.close();
    client = undefined;
    await tc?.stop();
    tc = undefined;
  });

  const silent = createLogger({ name: 't', level: 'silent' });
  const commit = (
    c: ClusterClient,
    groupId: string,
    offsets: { topic: string; partition: number; offset: number }[],
  ) => new GroupMembership(c, [...new Set(offsets.map((o) => o.topic))], { groupId }, silent).commit(offsets);
  async function producerId(c: ClusterClient): Promise<number> {
    const res = decodeJson(
      initProducerIdResponseSchema,
      await c.sendToController(ApiKey.InitProducerId, encodeJson({ transactionalId: null })),
      'InitProducerId response',
    );
    expect(res.errorCode).toBe(ErrorCode.NONE);
    return res.producerId;
  }
  const quorum = (b: Broker) => b.quorum!;
  const node = (b: Broker) => quorum(b).node!;
  const others = (b: Broker) => [...tc!.brokers.values()].filter((x) => x !== b);

  it('elects one leader, which is the only active controller, and runs without PostgreSQL or Redis', async () => {
    tc = await startCluster({ brokers: 3, controllerMode: 'raft' });
    expect(() => tc!.db).toThrow();
    const controller = await tc.waitForController();
    const leaders = [...tc.brokers.values()].filter((b) => node(b).state === 'leader');
    expect(leaders).toEqual([controller]);
    expect(controller.controller.mode).toBe('raft');
    // The controller epoch is the leader's Raft term, and every voter agrees on who leads.
    expect(controller.controller.controllerEpoch).toBe(node(controller).currentTerm);
    for (const b of tc.brokers.values()) expect(quorum(b).leaderId).toBe(controller.brokerId);
  });

  it('replicates and commits controller commands to every voter', async () => {
    tc = await startCluster({ brokers: 3, controllerMode: 'raft' });
    const controller = await tc.waitForController();
    client = new ClusterClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
    const admin = new AdminClient(client);
    await admin.createTopic({ name: 'orders', partitions: 3, replicationFactor: 3 });
    await tc.waitForTopic('orders', 3);

    const leader = node(controller);
    await waitFor(() => others(controller).every((b) => node(b).lastApplied === leader.commitIndex), {
      message: 'every voter to apply what the leader committed',
    });
    const images = [...tc.brokers.values()].map((b) => JSON.stringify(quorum(b).image.snapshot()));
    expect(new Set(images).size).toBe(1);
    expect(quorum(controller).image.topics.has('orders')).toBe(true);
    expect(
      quorum(controller)
        .image.brokerList()
        .map((b) => b.brokerId),
    ).toEqual([1, 2, 3]);

    // Each voter keeps the log in its own data directory.
    const saved = JSON.parse(
      await readFile(join(controller.config.dataDir, CONTROLLER_QUORUM_FILE), 'utf8'),
    ) as RaftHardState;
    expect(saved.currentTerm).toBe(leader.currentTerm);
    expect(JSON.stringify(saved.log)).toContain('orders');
  });

  it(
    'elects a replacement after the controller dies and keeps every committed write',
    { timeout: 60_000 },
    async () => {
      tc = await startCluster({ brokers: 3, controllerMode: 'raft' });
      const old = await tc.waitForController();
      const oldEpoch = old.controller.controllerEpoch;
      client = new ClusterClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
      const admin = new AdminClient(client);
      await admin.createTopic({ name: 'events', partitions: 1, replicationFactor: 3 });
      await tc.waitForTopic('events', 1);
      const producer = new Producer(client, { acks: 'all' });
      for (let i = 0; i < 20; i++) await producer.send({ topic: 'events', key: 'k', value: `v${i}` });

      await tc.killBroker(old.brokerId);
      const next = await tc.waitForController();
      expect(next).not.toBe(old);
      expect(next.controller.controllerEpoch).toBeGreaterThan(oldEpoch);
      // Leadership of the dead broker's partitions moved, and the new controller can still write metadata.
      await waitFor(() =>
        (next.metadata.topic('events')?.partitions ?? []).every(
          (p) => p.leader >= 0 && p.leader !== old.brokerId,
        ),
      );
      await admin.createTopic({ name: 'after-failover', partitions: 1, replicationFactor: 2 });
      await tc.waitForTopic('after-failover', 1);

      const consumer = new Consumer(client, { autoOffsetReset: 'earliest' });
      consumer.assign([{ topic: 'events', partition: 0 }]);
      const seen: string[] = [];
      await waitFor(async () => {
        for (const r of await consumer.poll(200)) seen.push(r.value!.toString());
        return seen.length >= 20;
      });
      expect(seen).toEqual(Array.from({ length: 20 }, (_, i) => `v${i}`));
      await consumer.close();
    },
  );

  it('rejects metadata writes from a follower and from a controller whose term has passed', async () => {
    tc = await startCluster({ brokers: 3, controllerMode: 'raft' });
    const controller = await tc.waitForController();
    const epoch = controller.controller.controllerEpoch;
    const follower = others(controller)[0]!;

    // A follower cannot write, under any epoch.
    await expect(
      quorum(follower).store.withControllerEpoch(epoch, async () => 'should not run'),
    ).rejects.toBeInstanceOf(StaleControllerEpochError);
    expect(
      await node(follower).append({ type: 'LeaderChange', controllerEpoch: 99, controllerId: 99 }),
    ).toBeNull();

    // A voter refuses AppendEntries and votes from an older term, over the wire.
    client = new ClusterClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
    const append = decodeJson(
      raftAppendResponseSchema,
      await client.send(
        follower.brokerId,
        ApiKey.RaftAppend,
        encodeJson({
          term: epoch - 1,
          leaderId: '99',
          prevLogIndex: 0,
          prevLogTerm: 0,
          entries: [{ term: epoch - 1, command: { type: 'Batch', controllerEpoch: epoch - 1, ops: [] } }],
          leaderCommit: 1,
        }),
      ),
      'RaftAppend response',
    );
    expect(append).toMatchObject({ errorCode: ErrorCode.NONE, success: false, term: epoch });
    const vote = decodeJson(
      raftVoteResponseSchema,
      await client.send(
        follower.brokerId,
        ApiKey.RaftVote,
        encodeJson({ term: epoch - 1, candidateId: '99', lastLogIndex: 1_000, lastLogTerm: epoch - 1 }),
      ),
      'RaftVote response',
    );
    expect(vote.voteGranted).toBe(false);

    // A new leader takes over; the old controller's epoch can no longer write anything.
    controller.controller.testHooks.beforeAction = undefined;
    quorum(controller).testHooks.isolated = true;
    const next = await waitFor(() => others(controller).find((b) => b.controller.isActive), {
      timeoutMs: 20_000,
      message: 'a new controller while the old one is cut off',
    });
    expect(next.controller.controllerEpoch).toBeGreaterThan(epoch);
    await waitFor(() => !controller.controller.isActive, {
      message: 'the cut-off controller to stop acting',
    });
    await expect(
      quorum(controller).store.withControllerEpoch(epoch, async () => 'should not run'),
    ).rejects.toBeInstanceOf(StaleControllerEpochError);
    await expect(
      quorum(next).store.withControllerEpoch(epoch, async () => 'should not run'),
    ).rejects.toBeInstanceOf(StaleControllerEpochError);

    // Back on the network, the old leader follows the new term and converges on the same image.
    quorum(controller).testHooks.isolated = false;
    await waitFor(
      () =>
        node(controller).currentTerm === node(next).currentTerm &&
        node(controller).lastApplied === node(next).commitIndex,
      { message: 'the old leader to rejoin as a follower' },
    );
    expect(node(controller).state).toBe('follower');
  });

  it(
    'fails an action that a cut-off controller resumes after a new one took over',
    { timeout: 60_000 },
    async () => {
      tc = await startCluster({ brokers: 3, controllerMode: 'raft' });
      const old = await tc.waitForController();
      let resume: () => void = () => {};
      const paused = new Promise<void>((r) => (resume = r));
      let reachedPause = false;
      old.controller.testHooks.beforeAction = async (action) => {
        if (action !== 'createTopic') return;
        reachedPause = true;
        await paused;
      };
      const stalled = old.controller.createTopics([
        { name: 'from-the-past', partitions: 1, replicationFactor: 1, config: {} },
      ]);
      await waitFor(() => reachedPause);
      quorum(old).testHooks.isolated = true;
      const next = await waitFor(() => others(old).find((b) => b.controller.isActive), { timeoutMs: 20_000 });
      await waitFor(() =>
        others(old).every((b) => b.metadata.controllerEpoch === next.controller.controllerEpoch),
      );

      // Brokers reject the old epoch, and the resumed action fails without changing anything.
      const codes = await old.controller.pushMetadata();
      expect([...codes.values()].filter((c) => c !== ErrorCode.REQUEST_TIMED_OUT)).toContain(
        ErrorCode.STALE_CONTROLLER_EPOCH,
      );
      resume();
      expect((await stalled).errorCode).toBe(ErrorCode.NOT_CONTROLLER);
      expect(old.controller.isActive).toBe(false);
      quorum(old).testHooks.isolated = false;
      await waitFor(() => node(old).lastApplied === node(next).commitIndex);
      expect(quorum(next).image.topics.has('from-the-past')).toBe(false);
      expect(quorum(old).image.topics.has('from-the-past')).toBe(false);
    },
  );

  it(
    'keeps consumer-group offsets and producer ids in the quorum across a controller failover',
    { timeout: 60_000 },
    async () => {
      tc = await startCluster({ brokers: 3, controllerMode: 'raft' });
      const old = await tc.waitForController();
      client = new ClusterClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
      const admin = new AdminClient(client);
      await admin.createTopic({ name: 'billing', partitions: 2, replicationFactor: 3 });
      await tc.waitForTopic('billing', 2);
      await commit(client, 'invoices', [
        { topic: 'billing', partition: 0, offset: 7 },
        { topic: 'billing', partition: 1, offset: 3 },
      ]);
      const firstIds = [await producerId(client), await producerId(client)];

      await tc.killBroker(old.brokerId);
      await tc.waitForController();
      const committed = await waitFor(
        async () => {
          try {
            const rows = await admin.committedOffsets('invoices');
            return rows.length === 2 ? rows : undefined;
          } catch {
            return undefined;
          }
        },
        { timeoutMs: 20_000, message: 'committed offsets from the new coordinator' },
      );
      expect(committed.map((o) => o.offset)).toEqual([7, 3]);
      const nextId = await waitFor(
        async () => {
          await client!.refreshMetadata().catch(() => undefined);
          return producerId(client!).catch(() => undefined);
        },
        {
          timeoutMs: 20_000,
          message: 'a producer id from the new controller',
        },
      );
      expect(nextId).toBeGreaterThan(Math.max(...firstIds));
    },
  );

  it(
    'restarts every broker and recovers the metadata from the quorum files alone',
    { timeout: 60_000 },
    async () => {
      tc = await startCluster({ brokers: 3, controllerMode: 'raft' });
      await tc.waitForController();
      client = new ClusterClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
      const admin = new AdminClient(client);
      await admin.createTopic({ name: 'durable', partitions: 2, replicationFactor: 3 });
      await tc.waitForTopic('durable', 2);
      await client.close();
      client = undefined;

      for (const id of [1, 2, 3]) await tc.stopBroker(id);
      for (const id of [1, 2, 3]) await tc.startBroker(id);
      const controller = await tc.waitForController();
      await tc.waitForTopic('durable', 2);
      expect(quorum(controller).image.topics.get('durable')?.partitionCount).toBe(2);
    },
  );

  it(
    'compacts the quorum log into snapshots and catches a restarted voter up',
    { timeout: 60_000 },
    async () => {
      tc = await startCluster({
        brokers: 3,
        controllerMode: 'raft',
        brokerConfig: {
          raft: { electionMinMs: 300, electionMaxMs: 600, heartbeatMs: 50, snapshotThreshold: 10 },
        },
      });
      const controller = await tc.waitForController();
      client = new ClusterClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
      const admin = new AdminClient(client);
      await admin.createTopic({ name: 'snap', partitions: 1, replicationFactor: 3 });
      await tc.waitForTopic('snap', 1);
      const follower = others(controller)[0]!;
      await tc.stopBroker(follower.brokerId);
      for (let i = 1; i <= 30; i++)
        await commit(client, 'snapshotters', [{ topic: 'snap', partition: 0, offset: i }]);
      expect(node(controller).snapshotIndex).toBeGreaterThan(0);

      const restarted = await tc.startBroker(follower.brokerId);
      await waitFor(
        () =>
          quorum(restarted).image.fetchOffsets('snapshotters', [{ topic: 'snap', partition: 0 }])[0]
            ?.offset === 30,
        { message: 'the restarted voter to catch up through a snapshot' },
      );
      expect(node(restarted).snapshotIndex).toBeGreaterThan(0);
    },
  );
});
