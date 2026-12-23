import { afterEach, describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import { AdminClient } from '@tributary/client';
import { startCluster, type TestCluster } from '../helpers/cluster.js';
import {
  brokerBindHostForToxiproxy,
  Toxiproxy,
  toxiproxyFirstPort,
  toxiproxyUpstreamHost,
} from '../helpers/toxiproxy.js';
import { ChaosVerifier } from '../helpers/verifier.js';

const PARTITIONS = 3;
const BROKERS = [1, 2, 3];
/** The proxies here start after the ones tests/integration/toxiproxy.test.ts uses. */
const FIRST_LINK_PORT = toxiproxyFirstPort + 3;

/**
 * Network partitions between brokers. Every follower reaches every leader only through its own Toxiproxy
 * proxy, so a test can cut one replication link (follower F to leader L) while clients, the controller
 * and the Redis heartbeats keep working, then heal it. The chaos verifier runs an acks=all load the whole
 * time and checks nothing acknowledged is lost, reordered or seen and then lost.
 */
describe('replication across cut and healed links between brokers', () => {
  const toxiproxy = new Toxiproxy();
  const links = new Map<string, string>();
  let tc: TestCluster | undefined;
  let verifier: ChaosVerifier | undefined;

  afterEach(async () => {
    await verifier?.stop().catch(() => undefined);
    verifier = undefined;
    for (const name of links.values()) await toxiproxy.deleteProxy(name);
    links.clear();
    await tc?.stop();
    tc = undefined;
  });

  const linkName = (follower: number, leader: number) => `trib-link-${follower}-to-${leader}`;
  const cut = (follower: number, leader: number) => toxiproxy.setEnabled(linkName(follower, leader), false);
  const heal = (follower: number, leader: number) => toxiproxy.setEnabled(linkName(follower, leader), true);

  /** The ISR the leader of `partition` currently holds. */
  const isrOf = (partition: number): number[] => {
    const leader = tc!.broker(1).metadata.partition('links', partition)!.leader;
    return tc!.broker(leader).replicas.get('links', partition)?.currentState.isr ?? [];
  };
  const leaderOf = (partition: number): number =>
    tc!.broker(1).metadata.partition('links', partition)!.leader;
  const fullIsrEverywhere = () =>
    Array.from({ length: PARTITIONS }, (_, p) => p).every((p) => isrOf(p).length === BROKERS.length);

  it(
    'drops a cut-off follower from the ISR, keeps writing, and lets it rejoin once the link heals',
    { timeout: 180_000 },
    async () => {
      tc = await startCluster({
        brokers: BROKERS.length,
        brokerConfig: { host: brokerBindHostForToxiproxy, advertisedHost: '127.0.0.1' },
      });
      let port = FIRST_LINK_PORT;
      for (const follower of BROKERS) {
        const ports = new Map<number, number>();
        for (const leader of BROKERS.filter((b) => b !== follower)) {
          const name = linkName(follower, leader);
          await toxiproxy.createProxy(name, port, `${toxiproxyUpstreamHost}:${tc.broker(leader).port}`);
          links.set(`${follower}-${leader}`, name);
          ports.set(leader, port++);
        }
        tc.broker(follower).fetchers.mapLeaderAddress = (leader) => ({
          host: '127.0.0.1',
          port: ports.get(leader.brokerId) ?? leader.port,
        });
      }

      const admin = new AdminClient({ bootstrap: tc.bootstrap });
      await admin.createTopic({ name: 'links', partitions: PARTITIONS, replicationFactor: 3 });
      await admin.close();
      await tc.waitForTopic('links', PARTITIONS);
      await waitFor(fullIsrEverywhere, {
        timeoutMs: 20_000,
        message: 'every replica in sync through the proxies',
      });

      verifier = new ChaosVerifier({
        bootstrap: tc.bootstrap,
        topic: 'links',
        partitions: PARTITIONS,
        keys: 6,
      });
      verifier.start();
      await verifier.waitForAcks(200);

      // 1. Cut one follower off from the leader of partition 0.
      const leader = leaderOf(0);
      const follower = BROKERS.find((b) => b !== leader)!;
      await cut(follower, leader);
      await waitFor(() => !isrOf(0).includes(follower), {
        timeoutMs: 15_000,
        message: `broker ${follower} to leave the ISR of partition 0 after its link to ${leader} was cut`,
      });
      const acked = verifier.ackedCount;
      await verifier.waitForAcks(acked + 200); // two of three replicas still meet min.insync.replicas

      await heal(follower, leader);
      await waitFor(fullIsrEverywhere, {
        timeoutMs: 30_000,
        message: `broker ${follower} to rejoin the ISR after the link healed`,
      });

      // 2. Isolate the leader from both followers: its partitions fall to an ISR of one.
      const isolated = leaderOf(0);
      const others = BROKERS.filter((b) => b !== isolated);
      for (const f of others) await cut(f, isolated);
      await waitFor(() => isrOf(0).length === 1 && isrOf(0)[0] === isolated, {
        timeoutMs: 15_000,
        message: `the ISR of partition 0 to shrink to its isolated leader ${isolated}`,
      });
      for (const f of others) await heal(f, isolated);
      await waitFor(fullIsrEverywhere, { timeoutMs: 30_000, message: 'the ISR to recover after healing' });
      await verifier.waitForAcks(verifier.ackedCount + 100);

      await verifier.stop();
      const report = await verifier.verify();
      verifier = undefined;
      expect(report.lost).toEqual([]);
      expect(report.outOfOrder).toEqual([]);
      expect(report.vanished).toEqual([]);
      expect(report.acked).toBeGreaterThan(500);
    },
  );
});
