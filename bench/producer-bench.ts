import { writeFile } from 'node:fs/promises';
import os from 'node:os';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { AdminClient, ClusterClient, Producer, type ProducerRecord } from '@tributary/client';
import { UnbatchedProducer } from './unbatched-producer.js';

export interface Workload {
  /** Records measured per case (after a warm-up). */
  records: number;
  valueBytes: number;
  /** Distinct keys; records spread over the partitions by key. */
  keys: number;
  /** send() calls outstanding at once. */
  window: number;
}

export interface BenchResult {
  producer: string;
  acks: '1' | 'all';
  records: number;
  seconds: number;
  recordsPerSec: number;
  mbPerSec: number;
  p50Ms: number;
  p99Ms: number;
  /** Produce requests sent while measuring. */
  requests: number;
}

interface Sender {
  send(record: ProducerRecord): Promise<unknown>;
  requests(): number;
  close(): Promise<void>;
}

const percentile = (sorted: Float64Array, p: number): number =>
  sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))] ?? 0;

/** Sends `w.records` keyed records through `sender`, `w.window` at a time, timing each send. */
async function measure(
  producer: string,
  acks: '1' | 'all',
  sender: Sender,
  topic: string,
  w: Workload,
): Promise<BenchResult> {
  const value = Buffer.alloc(w.valueBytes, 'v');
  const send = (i: number) => sender.send({ topic, key: `key-${i % w.keys}`, value });
  // Warm up: connections, metadata and (for the idempotent producer) the producer id.
  await Promise.all(Array.from({ length: Math.min(200, w.records) }, (_, i) => send(i)));
  const requestsBefore = sender.requests();
  const latencies = new Float64Array(w.records);
  let next = 0;
  const start = performance.now();
  const worker = async (): Promise<void> => {
    for (let i = next++; i < w.records; i = next++) {
      const t0 = performance.now();
      await send(i);
      latencies[i] = performance.now() - t0;
    }
  };
  await Promise.all(Array.from({ length: w.window }, worker));
  const seconds = (performance.now() - start) / 1000;
  latencies.sort();
  return {
    producer,
    acks,
    records: w.records,
    seconds,
    recordsPerSec: w.records / seconds,
    mbPerSec: (w.records * w.valueBytes) / seconds / (1024 * 1024),
    p50Ms: percentile(latencies, 50),
    p99Ms: percentile(latencies, 99),
    requests: sender.requests() - requestsBefore,
  };
}

/** Runs every producer and acks setting against a cluster that already has `topic`. */
export async function runProducerBench(
  bootstrap: string,
  topic: string,
  w: Workload,
): Promise<BenchResult[]> {
  const results: BenchResult[] = [];
  for (const acks of [1, 'all'] as const) {
    const label = acks === 1 ? '1' : 'all';
    const cases: [string, (c: ClusterClient) => Sender][] = [
      [
        'unbatched (before Phase 6)',
        (c) => {
          const p = new UnbatchedProducer(c, { acks });
          return { send: (r) => p.send(r), requests: () => p.requests, close: async () => undefined };
        },
      ],
      [
        'batching (defaults)',
        (c) => {
          const p = new Producer(c, { acks });
          return { send: (r) => p.send(r), requests: () => p.stats.requests, close: () => p.close() };
        },
      ],
      [
        'batching + gzip',
        (c) => {
          const p = new Producer(c, { acks, compression: 'gzip' });
          return { send: (r) => p.send(r), requests: () => p.stats.requests, close: () => p.close() };
        },
      ],
    ];
    for (const [name, make] of cases) {
      const client = new ClusterClient({ bootstrap, clientId: 'bench' });
      const sender = make(client);
      try {
        results.push(await measure(name, label, sender, topic, w));
      } finally {
        await sender.close();
        await client.close();
      }
    }
  }
  return results;
}

const fixed = (n: number, digits: number): string => n.toFixed(digits);

/** The bench/results.md report. */
export function formatResults(results: BenchResult[], w: Workload, setup: string): string {
  const cpus = os.cpus();
  const lines = [
    '# Benchmark results',
    '',
    'Recorded with `npm run bench` (`bench/producer-bench.ts`). Every optimization is compared against these numbers rather than a guess.',
    '',
    '## Producer: batching against the unbatched producer',
    '',
    `- Date: ${new Date().toISOString().slice(0, 10)}`,
    `- Machine: ${cpus[0]?.model.trim() ?? 'unknown CPU'} (${cpus.length} logical cores), ${fixed(os.totalmem() / 1024 ** 3, 1)} GB RAM, ${os.type()} ${os.release()}, Node ${process.version}`,
    `- Setup: ${setup}`,
    `- Workload: ${w.records.toLocaleString('en-US')} records of ${w.valueBytes} bytes per case over ${w.keys.toLocaleString('en-US')} keys, ${w.window} sends in flight, after a 200-record warm-up. Latency is from send() to the acknowledgement.`,
    '',
    '| Producer | acks | Records/s | MB/s | p50 (ms) | p99 (ms) | Produce requests |',
    '| --- | --- | ---: | ---: | ---: | ---: | ---: |',
    ...results.map(
      (r) =>
        `| ${r.producer} | ${r.acks} | ${Math.round(r.recordsPerSec).toLocaleString('en-US')} | ${fixed(r.mbPerSec, 2)} | ${fixed(r.p50Ms, 1)} | ${fixed(r.p99Ms, 1)} | ${r.requests.toLocaleString('en-US')} |`,
    ),
    '',
  ];
  for (const acks of ['1', 'all'] as const) {
    const base = results.find((r) => r.acks === acks && r.producer.startsWith('unbatched'));
    const batched = results.find((r) => r.acks === acks && r.producer === 'batching (defaults)');
    if (base && batched) {
      lines.push(
        `With acks=${acks}, batching sends ${fixed(batched.recordsPerSec / base.recordsPerSec, 1)}x the records per second with ${fixed(base.requests / Math.max(1, batched.requests), 0)}x fewer Produce requests.`,
        '',
      );
    }
  }
  return lines.join('\n');
}

async function main(): Promise<void> {
  process.env.TRIB_LOG_LEVEL ??= 'warn';
  const records = Number(process.argv.find((a) => a.startsWith('--records='))?.split('=')[1] ?? 20_000);
  const workload: Workload = { records, valueBytes: 100, keys: 1_000, window: 500 };
  const { startCluster } = await import('../tests/helpers/cluster.js');
  const tc = await startCluster({ brokers: 3 });
  try {
    const admin = new AdminClient({ bootstrap: tc.bootstrap });
    await admin.createTopic({ name: 'bench', partitions: 6, replicationFactor: 3 });
    await admin.close();
    await tc.waitForTopic('bench', 6);
    const results = await runProducerBench(tc.bootstrap, 'bench', workload);
    const setup =
      'three brokers started in-process (`tests/helpers/cluster.ts`, sharing one Node process and event loop with the producer), PostgreSQL and Redis from Docker Compose, topic with 6 partitions and replication factor 3 (min.insync.replicas 2)';
    const path = fileURLToPath(new URL('./results.md', import.meta.url));
    // Format like the rest of the repository, so the file passes `npm run lint` as written.
    const { format, resolveConfig } = await import('prettier');
    const report = await format(formatResults(results, workload, setup), {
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
