import { afterEach, describe, expect, it } from 'vitest';
import { delay, waitFor } from '@tributary/common';
import { AdminClient, ClusterClient } from '@tributary/client';
import { startCluster, type TestCluster } from '../helpers/cluster.js';
import { ChaosVerifier, seededRandom } from '../helpers/verifier.js';

/**
 * Phase 4 "Done when": the chaos verifier kills the leader during an acks=all load in 20 seeded runs and
 * finds no lost acknowledged record (in-process brokers; tests/chaos runs the same check in containers).
 */
describe('chaos verifier: leader killed during an acks=all load', () => {
  let tc: TestCluster | undefined;
  afterEach(async () => {
    await tc?.stop();
    tc = undefined;
  });

  const SEEDS = Array.from({ length: 20 }, (_, i) => 1000 + i);

  it.each(SEEDS)('seed %i: no lost, reordered or vanished records', { timeout: 120_000 }, async (seed) => {
    const random = seededRandom(seed);
    const partitions = 3;
    tc = await startCluster({ brokers: 3 });
    const admin = new AdminClient(new ClusterClient({ bootstrap: tc.bootstrap }));
    await admin.createTopic({ name: 'verify', partitions, replicationFactor: 3 });
    await admin.close();
    await tc.waitForTopic('verify', partitions);

    const verifier = new ChaosVerifier({ bootstrap: tc.bootstrap, topic: 'verify', partitions });
    verifier.start();
    await verifier.waitForAcks(20 + Math.floor(random() * 100));

    // Kill the leader of a seeded partition, let the load run through the failover, then bring it back.
    const victimPartition = Math.floor(random() * partitions);
    const victim = tc
      .broker([...tc.brokers.keys()][0]!)
      .metadata.partition('verify', victimPartition)!.leader;
    const ackedBeforeKill = verifier.ackedCount;
    await tc.killBroker(victim);
    await delay(1_500 + Math.floor(random() * 2_000));
    await verifier.waitForAcks(ackedBeforeKill + 20);
    await tc.restartBroker(victim);
    await delay(500 + Math.floor(random() * 1_000));
    await verifier.stop();

    // Let the restarted broker catch up so every partition is whole again before reading.
    await waitFor(
      () =>
        [...tc!.brokers.values()].every((b) =>
          Array.from({ length: partitions }, (_, p) => b.metadata.partition('verify', p)).every(
            (p) => p !== undefined && p.leader >= 0 && p.isr.length === 3,
          ),
        ),
      { timeoutMs: 30_000, message: 'every partition back to three in-sync replicas' },
    );
    const report = await verifier.verify(tc.bootstrap);
    expect(report.lost, `seed ${seed}: lost acknowledged records`).toEqual([]);
    expect(report.outOfOrder, `seed ${seed}: per-key order broken`).toEqual([]);
    expect(report.vanished, `seed ${seed}: consumer saw records that vanished`).toEqual([]);
    expect(report.acked).toBeGreaterThan(ackedBeforeKill);
    expect(report.finalRecords).toBeGreaterThanOrEqual(report.acked);
  });
});
