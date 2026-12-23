import { afterEach, describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import { AdminClient, ClusterClient, Consumer, Producer } from '@tributary/client';
import { startCluster, type TestCluster } from '../helpers/cluster.js';

describe('broker Prometheus metrics', () => {
  let tc: TestCluster | undefined;
  let client: ClusterClient | undefined;
  let producer: Producer | undefined;
  let consumer: Consumer | undefined;

  afterEach(async () => {
    await consumer?.close();
    await producer?.close();
    await client?.close();
    await tc?.stop();
    consumer = undefined;
    producer = undefined;
    client = undefined;
    tc = undefined;
  });

  it('exposes live request, byte, duration and replica health metrics on every broker', async () => {
    tc = await startCluster({ brokers: 3 });
    client = new ClusterClient({ bootstrap: tc.bootstrap });
    await new AdminClient(client).createTopic({ name: 'metrics', partitions: 1, replicationFactor: 3 });
    await tc.waitForTopic('metrics', 1);

    const partition = await client.partition('metrics', 0);
    producer = new Producer(client, { acks: 1, idempotent: false, lingerMs: 0 });
    await producer.send({ topic: 'metrics', partition: 0, value: 'sample' });

    consumer = new Consumer(client, { autoOffsetReset: 'earliest', fetchMaxWaitMs: 20 });
    consumer.assign([{ topic: 'metrics', partition: 0 }]);
    const records = await waitFor(async () => {
      const polled = await consumer!.poll(20);
      return polled.length > 0 ? polled : undefined;
    });
    expect(records.map((record) => record.value?.toString())).toEqual(['sample']);

    for (const broker of tc.brokers.values()) {
      expect(broker.metricsPort).toBeGreaterThan(0);
      const response = await fetch(`http://127.0.0.1:${broker.metricsPort}/metrics`);
      expect(response.status).toBe(200);
      const body = await response.text();
      expect(body).toContain('trib_under_replicated_partitions 0');
      expect(body).toContain('trib_offline_partitions 0');
    }

    const leader = tc.broker(partition.leader);
    const body = await (await fetch(`http://127.0.0.1:${leader.metricsPort}/metrics`)).text();
    expect(body).toMatch(/trib_produce_requests_total\{acks="1"\} [1-9]\d*/);
    expect(body).toMatch(/trib_fetch_requests_total\{kind="consumer"\} [1-9]\d*/);
    expect(body).toMatch(/trib_bytes_in_total [1-9]\d*/);
    expect(body).toMatch(/trib_bytes_out_total [1-9]\d*/);
    expect(body).toMatch(/trib_topic_bytes_in_total\{topic="metrics"\} [1-9]\d*/);
    expect(body).toMatch(/trib_topic_bytes_out_total\{topic="metrics",kind="consumer"\} [1-9]\d*/);
    expect(body).toMatch(/trib_request_duration_seconds_count\{api="Produce"\} [1-9]\d*/);
  });

  it('counts each under-replicated and offline partition once across the cluster', async () => {
    tc = await startCluster({ brokers: 3 });
    client = new ClusterClient({ bootstrap: tc.bootstrap });
    const admin = new AdminClient(client);
    await admin.createTopic({ name: 'health', partitions: 3, replicationFactor: 3 });
    await admin.createTopic({ name: 'single', partitions: 1, replicationFactor: 1 });
    await tc.waitForTopic('health', 3);
    await tc.waitForTopic('single', 1);
    const single = await client.partition('single', 0);

    /** Sums one gauge over the brokers still running, as the Grafana panels do. */
    const clusterTotal = async (metric: string): Promise<number> => {
      let total = 0;
      for (const broker of tc!.brokers.values()) {
        const body = await (await fetch(`http://127.0.0.1:${broker.metricsPort}/metrics`)).text();
        const line = body.split('\n').find((l) => l.startsWith(`${metric} `));
        total += Number(line?.split(' ')[1] ?? 0);
      }
      return total;
    };

    expect(await clusterTotal('trib_under_replicated_partitions')).toBe(0);
    expect(await clusterTotal('trib_offline_partitions')).toBe(0);

    // The only replica of `single` goes down: every partition of `health` loses one replica too.
    await tc.stopBroker(single.leader);
    await waitFor(async () => (await clusterTotal('trib_under_replicated_partitions')) === 3, {
      timeoutMs: 20_000,
      message: 'three under-replicated partitions, counted once each',
    });
    await waitFor(async () => (await clusterTotal('trib_offline_partitions')) === 1, {
      timeoutMs: 20_000,
      message: 'one offline partition, counted once',
    });

    await tc.restartBroker(single.leader);
    await waitFor(
      async () =>
        (await clusterTotal('trib_under_replicated_partitions')) === 0 &&
        (await clusterTotal('trib_offline_partitions')) === 0,
      { timeoutMs: 30_000, message: 'health to clear after the restart' },
    );
  });
});
