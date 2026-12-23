import { writeFile } from 'node:fs/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { AdminClient } from '@tributary/client';

/**
 * The Phase 8 demo: kills a broker during a live acks=all load, brings it back, and shows that nothing
 * acknowledged was lost. Three brokers run in this process (like the benchmark), so it needs only
 * PostgreSQL and Redis: `docker compose -f docker/docker-compose.yml up -d --wait postgres redis`.
 *
 *   npm run demo:failover                 # prints the timeline and the verifier's report
 *   npm run demo:failover -- --record     # also writes docs/demo/failover.md
 */
async function main(): Promise<void> {
  process.env.TRIB_LOG_LEVEL ??= 'error';
  const record = process.argv.includes('--record');
  const { startCluster } = await import('../tests/helpers/cluster.js');
  const { ChaosVerifier } = await import('../tests/helpers/verifier.js');
  const lines: string[] = [];
  const t0 = performance.now();
  const say = (text: string) => {
    const line = `[${((performance.now() - t0) / 1000).toFixed(1).padStart(5)} s] ${text}`;
    lines.push(line);
    process.stdout.write(`${line}\n`);
  };

  const tc = await startCluster({ brokers: 3 });
  try {
    const admin = new AdminClient({ bootstrap: tc.bootstrap });
    await admin.createTopic({ name: 'demo', partitions: 6, replicationFactor: 3 });
    await tc.waitForTopic('demo', 6);
    const leaders = async () =>
      (await admin.describeTopics(['demo']))[0]!.partitions
        .map((p) => `p${p.partition}→${p.leader}`)
        .join(' ');
    say(
      `3 brokers up, controller is broker ${tc.activeController()?.brokerId}; topic demo: ${await leaders()}`,
    );

    const verifier = new ChaosVerifier({ bootstrap: tc.bootstrap, topic: 'demo', partitions: 6, keys: 12 });
    verifier.start();
    say('producing numbered records on 12 keys with acks=all');

    let lastAcked = 0;
    const tick = () => {
      const acked = verifier.ackedCount;
      say(`acked ${String(acked).padStart(6)} (+${acked - lastAcked}/s)`);
      lastAcked = acked;
    };
    const every = (seconds: number) =>
      new Promise<void>((resolve) => {
        let n = 0;
        const timer = setInterval(() => {
          tick();
          if (++n >= seconds) {
            clearInterval(timer);
            resolve();
          }
        }, 1_000);
      });

    await every(3);
    const victim = (await admin.describeTopics(['demo']))[0]!.partitions[0]!.leader;
    say(`killing broker ${victim} (leader of p0) with no clean shutdown`);
    await tc.killBroker(victim);
    await every(6);
    say(`leaders now: ${await leaders()}`);
    say(`restarting broker ${victim}`);
    await tc.restartBroker(victim);
    await every(5);
    say(`leaders now: ${await leaders()}`);

    await verifier.stop();
    // The restarted broker listens on a new port, so read with the current addresses.
    const report = await verifier.verify(tc.bootstrap);
    say(
      `verifier: ${report.acked} acknowledged, ${report.failed} sends failed, ` +
        `${report.finalRecords} records in the log, ${report.duplicates} duplicates`,
    );
    say(
      `lost acknowledged records: ${report.lost.length}, out of order: ${report.outOfOrder.length}, ` +
        `seen then vanished: ${report.vanished.length}`,
    );
    await admin.close();
    if (report.lost.length || report.outOfOrder.length || report.vanished.length) process.exitCode = 1;

    if (record) {
      const path = fileURLToPath(new URL('../docs/demo/failover.md', import.meta.url));
      await writeFile(
        path,
        [
          '# Demo: killing a broker during a live load',
          '',
          `Recorded with \`npm run demo:failover -- --record\` on ${new Date().toISOString().slice(0, 10)}, Node ${process.version}. Three brokers run in one process with the producer and the verifier; the killed broker gets no clean shutdown, so its lease and heartbeat expire on their own.`,
          '',
          '```text',
          ...lines,
          '```',
          '',
        ].join('\n'),
      );
    }
  } finally {
    await tc.stop();
  }
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  main().catch((err: unknown) => {
    process.stderr.write(`${(err as Error).stack ?? String(err)}\n`);
    process.exitCode = 1;
  });
}
