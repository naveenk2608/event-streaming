import { writeFile } from 'node:fs/promises';
import os from 'node:os';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { AdminClient, ClusterClient, Consumer, Producer } from '@tributary/client';

/** One row of the record size and batch size sweep. */
export interface SweepCase {
  valueBytes: number;
  batchSize: number;
}

export interface SweepResult extends SweepCase {
  records: number;
  recordsPerSec: number;
  mbPerSec: number;
  /** send() to acknowledgement. */
  ackP50Ms: number;
  ackP99Ms: number;
  /** send() to the record reaching a consumer's poll. */
  e2eP50Ms: number;
  e2eP99Ms: number;
}

export interface SweepOptions {
  /** Upper bound on records per case; large records use fewer so each case moves about `bytesPerCase`. */
  maxRecords: number;
  bytesPerCase: number;
  partitions: number;
  /** send() calls outstanding at once. */
  window: number;
}

const percentile = (sorted: Float64Array, p: number): number =>
  sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))] ?? 0;

/**
 * Produces with acks=all through the batching producer while a consumer reads the same topic, and times
 * each record from send() to its acknowledgement and to the consumer. Producer and consumer share this
 * process's clock, so end-to-end latency needs no clock sync.
 */
export async function runSweepCase(
  bootstrap: string,
  topic: string,
  c: SweepCase,
  o: SweepOptions,
): Promise<SweepResult> {
  const records = Math.max(1_000, Math.min(o.maxRecords, Math.floor(o.bytesPerCase / c.valueBytes)));
  const producerClient = new ClusterClient({ bootstrap, clientId: 'bench-e2e-producer' });
  const consumerClient = new ClusterClient({ bootstrap, clientId: 'bench-e2e-consumer' });
  const producer = new Producer(producerClient, { acks: 'all', batchSize: c.batchSize });
  const admin = new AdminClient(consumerClient);
  const consumer = new Consumer(consumerClient, { fetchMaxWaitMs: 100 });
  const partitions = Array.from({ length: o.partitions }, (_, partition) => partition);
  consumer.assign(partitions.map((partition) => ({ topic, partition })));
  for (const p of partitions) consumer.seek(topic, p, await admin.listOffset(topic, p, 'latest'));

  const sentAt = new Float64Array(records);
  const acks = new Float64Array(records);
  const e2e = new Float64Array(records);
  let received = 0;
  let reading = true;
  const reader = (async () => {
    while (reading && received < records) {
      for (const r of await consumer.poll(100)) {
        const i = Number(r.key!.toString());
        if (i >= 0 && i < records && e2e[i] === 0) {
          e2e[i] = performance.now() - sentAt[i]!;
          received += 1;
        }
      }
    }
  })();

  const value = Buffer.alloc(c.valueBytes, 'v');
  let next = 0;
  const start = performance.now();
  const worker = async (): Promise<void> => {
    for (let i = next++; i < records; i = next++) {
      sentAt[i] = performance.now();
      await producer.send({ topic, key: String(i), value });
      acks[i] = performance.now() - sentAt[i]!;
    }
  };
  await Promise.all(Array.from({ length: o.window }, worker));
  const seconds = (performance.now() - start) / 1000;
  const deadline = performance.now() + 30_000;
  while (received < records && performance.now() < deadline) await new Promise((r) => setTimeout(r, 20));
  reading = false;
  await reader;
  await producer.close();
  await producerClient.close();
  await consumerClient.close();
  if (received < records) throw new Error(`consumer saw ${received} of ${records} records`);

  acks.sort();
  e2e.sort();
  return {
    ...c,
    records,
    recordsPerSec: records / seconds,
    mbPerSec: (records * c.valueBytes) / seconds / (1024 * 1024),
    ackP50Ms: percentile(acks, 50),
    ackP99Ms: percentile(acks, 99),
    e2eP50Ms: percentile(e2e, 50),
    e2eP99Ms: percentile(e2e, 99),
  };
}

const fixed = (n: number, digits: number): string => n.toFixed(digits);
const kib = (bytes: number): string => (bytes >= 1024 ? `${bytes / 1024} KiB` : `${bytes} B`);

export function formatSweep(results: SweepResult[], o: SweepOptions, setup: string): string {
  const cpus = os.cpus();
  return [
    '# End-to-end latency, record sizes and batch sizes',
    '',
    'Recorded with `npm run bench:e2e` (`bench/e2e-bench.ts`). The producer comparison against the unbatched baseline is in [results.md](./results.md).',
    '',
    `- Date: ${new Date().toISOString().slice(0, 10)}`,
    `- Machine: ${cpus[0]?.model.trim() ?? 'unknown CPU'} (${cpus.length} logical cores), ${fixed(os.totalmem() / 1024 ** 3, 1)} GB RAM, ${os.type()} ${os.release()}, Node ${process.version}`,
    `- Setup: ${setup}`,
    `- Workload: the batching producer with acks=all and default linger (5 ms), ${o.window} sends in flight, each case moving about ${fixed(o.bytesPerCase / 1024 ** 2, 0)} MiB (at most ${o.maxRecords.toLocaleString('en-US')} records), while one consumer reads every partition. Ack latency is send() to acknowledgement; end-to-end latency is send() to the record coming out of the consumer's poll().`,
    '',
    '| Record size | batch.size | Records | Records/s | MB/s | Ack p50 (ms) | Ack p99 (ms) | E2E p50 (ms) | E2E p99 (ms) |',
    '| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |',
    ...results.map(
      (r) =>
        `| ${kib(r.valueBytes)} | ${kib(r.batchSize)} | ${r.records.toLocaleString('en-US')} | ${Math.round(r.recordsPerSec).toLocaleString('en-US')} | ${fixed(r.mbPerSec, 2)} | ${fixed(r.ackP50Ms, 1)} | ${fixed(r.ackP99Ms, 1)} | ${fixed(r.e2eP50Ms, 1)} | ${fixed(r.e2eP99Ms, 1)} |`,
    ),
    '',
  ].join('\n');
}

async function main(): Promise<void> {
  process.env.TRIB_LOG_LEVEL ??= 'warn';
  const arg = (name: string, fallback: number) =>
    Number(process.argv.find((a) => a.startsWith(`--${name}=`))?.split('=')[1] ?? fallback);
  const options: SweepOptions = {
    maxRecords: arg('records', 20_000),
    bytesPerCase: arg('mib', 16) * 1024 * 1024,
    partitions: 6,
    window: 500,
  };
  const cases: SweepCase[] = [];
  for (const valueBytes of [100, 1_024, 10_240]) {
    for (const batchSize of [16_384, 131_072]) cases.push({ valueBytes, batchSize });
  }
  const { startCluster } = await import('../tests/helpers/cluster.js');
  const tc = await startCluster({ brokers: 3 });
  try {
    const admin = new AdminClient({ bootstrap: tc.bootstrap });
    await admin.createTopic({ name: 'bench-e2e', partitions: options.partitions, replicationFactor: 3 });
    await admin.close();
    await tc.waitForTopic('bench-e2e', options.partitions);
    const results: SweepResult[] = [];
    for (const c of cases) {
      results.push(await runSweepCase(tc.bootstrap, 'bench-e2e', c, options));
      process.stderr.write(`done: ${kib(c.valueBytes)} records, batch.size ${kib(c.batchSize)}\n`);
    }
    const setup =
      'three brokers started in-process (`tests/helpers/cluster.ts`, sharing one Node process and event loop with the producer and consumer), PostgreSQL and Redis in Docker, topic with 6 partitions and replication factor 3 (min.insync.replicas 2)';
    const path = fileURLToPath(new URL('./e2e-results.md', import.meta.url));
    const { format, resolveConfig } = await import('prettier');
    const report = await format(formatSweep(results, options, setup), {
      ...(await resolveConfig(path)),
      filepath: path,
    });
    await writeFile(path, report);
    process.stdout.write(report);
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
