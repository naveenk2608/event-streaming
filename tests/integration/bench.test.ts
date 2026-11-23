import { afterEach, describe, expect, it } from 'vitest';
import { AdminClient } from '@tributary/client';
import { formatResults, runProducerBench, type Workload } from '../../bench/producer-bench.js';
import { startCluster, type TestCluster } from '../helpers/cluster.js';

describe('producer benchmark', () => {
  let tc: TestCluster | undefined;
  afterEach(async () => {
    await tc?.stop();
    tc = undefined;
  });

  it(
    'runs every case, and batching needs far fewer requests than the unbatched producer',
    { timeout: 120_000 },
    async () => {
      tc = await startCluster({ brokers: 3 });
      const admin = new AdminClient({ bootstrap: tc.bootstrap });
      await admin.createTopic({ name: 'bench', partitions: 6, replicationFactor: 3 });
      await admin.close();
      await tc.waitForTopic('bench', 6);

      const workload: Workload = { records: 600, valueBytes: 50, keys: 60, window: 60 };
      const results = await runProducerBench(tc.bootstrap, 'bench', workload);
      expect(results.map((r) => `${r.producer}/${r.acks}`)).toEqual([
        'unbatched (before Phase 6)/1',
        'batching (defaults)/1',
        'batching + gzip/1',
        'unbatched (before Phase 6)/all',
        'batching (defaults)/all',
        'batching + gzip/all',
      ]);
      for (const acks of ['1', 'all']) {
        const [unbatched, batched, gzip] = results.filter((r) => r.acks === acks);
        expect(unbatched!.requests).toBeGreaterThanOrEqual(workload.records);
        expect(batched!.requests).toBeLessThan(unbatched!.requests / 4);
        expect(gzip!.requests).toBeLessThan(unbatched!.requests / 4);
      }
      for (const r of results) expect(r.recordsPerSec).toBeGreaterThan(0);

      const report = formatResults(results, workload, 'test');
      expect(report).toContain('| Producer | acks | Records/s |');
      expect(report).toMatch(/With acks=all, batching sends [\d.]+x the records per second/);
    },
  );
});
