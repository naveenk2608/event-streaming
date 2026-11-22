import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { delay, waitFor } from '@tributary/common';
import { AdminClient, ClusterClient } from '@tributary/client';
import { ChaosVerifier, seededRandom } from '../helpers/verifier.js';
import { DockerCluster } from './helpers/docker-cluster.js';

/**
 * Phase 4 "Done when" with real broker processes in containers (ADR 0003): leaders killed with SIGKILL
 * under an acks=all load lose no acknowledged record, and a follower frozen with `docker pause` leaves the
 * ISR and comes back when it resumes.
 */
describe('replication under real kills and pauses (containers)', () => {
  const dc = new DockerCluster('trib-chaos-replication');
  const seeds = Number(process.env.CHAOS_SEEDS ?? 20);

  async function view() {
    for (const id of [1, 2, 3]) {
      const meta = await dc.metadataFrom(id);
      if (meta) return meta;
    }
    return undefined;
  }

  async function healthy(topic: string, partitions: number, timeoutMs = 120_000) {
    await waitFor(
      async () => {
        const metas = await Promise.all([1, 2, 3].map((id) => dc.metadataFrom(id)));
        return metas.every((m) => {
          const t = m?.topics.find((x) => x.name === topic);
          return (
            m !== undefined &&
            m.brokers.length === 3 &&
            t !== undefined &&
            t.partitions.length === partitions &&
            t.partitions.every((p) => p.leader > 0 && p.isr.length === 3)
          );
        });
      },
      { timeoutMs, intervalMs: 250, message: `${topic} fully replicated on three live brokers` },
    );
  }

  beforeAll(async () => {
    await dc.up();
    await waitFor(async () => (await view())?.brokers.length === 3, { timeoutMs: 120_000, intervalMs: 500 });
  }, 1_200_000);

  afterAll(async () => {
    await dc.down();
  }, 300_000);

  it.each(Array.from({ length: seeds }, (_, i) => 2000 + i))(
    'seed %i: killing a leader under acks=all load loses no acknowledged record',
    async (seed) => {
      const random = seededRandom(seed);
      const topic = `verify-${seed}`;
      const partitions = 3;
      const admin = new AdminClient(new ClusterClient({ bootstrap: dc.bootstrap, metadataTimeoutMs: 2_000 }));
      try {
        await admin.createTopic({ name: topic, partitions, replicationFactor: 3 });
      } finally {
        await admin.close();
      }
      await healthy(topic, partitions);

      const verifier = new ChaosVerifier({
        bootstrap: dc.bootstrap,
        topic,
        partitions,
        deliveryTimeoutMs: 90_000,
      });
      verifier.start();
      await verifier.waitForAcks(20 + Math.floor(random() * 100), 60_000);
      const victimPartition = Math.floor(random() * partitions);
      const victim = (await view())!.topics.find((t) => t.name === topic)!.partitions[victimPartition]!
        .leader;
      const before = verifier.ackedCount;
      await dc.kill(`broker-${victim}`);
      await delay(2_000 + Math.floor(random() * 4_000));
      await verifier.waitForAcks(before + 20, 90_000);
      await dc.start(`broker-${victim}`);
      await delay(1_000 + Math.floor(random() * 2_000));
      await verifier.stop();

      await healthy(topic, partitions);
      const report = await verifier.verify(dc.bootstrap);
      expect(report.lost, `seed ${seed}: lost acknowledged records`).toEqual([]);
      expect(report.outOfOrder, `seed ${seed}: per-key order broken`).toEqual([]);
      expect(report.vanished, `seed ${seed}: consumer saw records that vanished`).toEqual([]);
      expect(report.acked).toBeGreaterThan(before);
    },
    300_000,
  );

  it('shrinks the ISR while a follower is frozen with docker pause and grows it after unpause', async () => {
    const admin = new AdminClient(new ClusterClient({ bootstrap: dc.bootstrap, metadataTimeoutMs: 2_000 }));
    try {
      await admin.createTopic({ name: 'paused-follower', partitions: 1, replicationFactor: 3 });
    } finally {
      await admin.close();
    }
    await healthy('paused-follower', 1);
    const p = (await view())!.topics.find((t) => t.name === 'paused-follower')!.partitions[0]!;
    const follower = p.replicas.find((id) => id !== p.leader)!;
    const isrOf = async () =>
      (await dc.metadataFrom(p.leader))?.topics.find((t) => t.name === 'paused-follower')?.partitions[0]
        ?.isr ?? [];

    await dc.pause(`broker-${follower}`);
    try {
      await waitFor(async () => !(await isrOf()).includes(follower), {
        timeoutMs: 60_000,
        intervalMs: 500,
        message: 'the frozen follower to leave the ISR',
      });
    } finally {
      await dc.unpause(`broker-${follower}`);
    }
    await waitFor(async () => (await isrOf()).includes(follower), {
      timeoutMs: 90_000,
      intervalMs: 500,
      message: 'the resumed follower to rejoin the ISR',
    });
  }, 300_000);
});
