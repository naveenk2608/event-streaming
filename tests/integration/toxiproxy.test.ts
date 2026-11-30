import { afterEach, describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import {
  AdminClient,
  ClusterClient,
  Consumer,
  Producer,
  type ConsumerRecord,
  type ProducerStats,
} from '@tributary/client';
import { startCluster, type TestCluster } from '../helpers/cluster.js';
import {
  brokerBindHostForToxiproxy,
  Toxiproxy,
  toxiproxyFirstPort,
  toxiproxyUpstreamHost,
} from '../helpers/toxiproxy.js';

const KEYS = 6;
const PER_KEY = 40;
const PARTITIONS = 3;
/**
 * Toxiproxy cuts each connection once this many response bytes have passed. A Produce response for one
 * partition is about 50 bytes, so every connection carries two answers and drops the third, after the
 * broker has already appended its batch. The producer sees the connection close and retries.
 */
const RESPONSE_BYTES_PER_CONNECTION = 120;

describe('producing through Toxiproxy while it drops produce responses', () => {
  const toxiproxy = new Toxiproxy();
  const proxies: string[] = [];
  const clients: ClusterClient[] = [];
  let tc: TestCluster | undefined;

  afterEach(async () => {
    for (const name of proxies.splice(0)) await toxiproxy.deleteProxy(name);
    for (const c of clients.splice(0)) await c.close();
    await tc?.stop();
    tc = undefined;
  });

  /** A 3-broker cluster with one proxy per broker, and a client that reaches the brokers only through them. */
  async function setup(topic: string): Promise<ClusterClient> {
    tc = await startCluster({
      brokers: 3,
      brokerConfig: { host: brokerBindHostForToxiproxy, advertisedHost: '127.0.0.1' },
    });
    const admin = new AdminClient({ bootstrap: tc.bootstrap });
    await admin.createTopic({ name: topic, partitions: PARTITIONS, replicationFactor: 3 });
    await admin.close();
    await tc.waitForTopic(topic, PARTITIONS);
    const proxyPort = new Map<number, number>();
    for (const id of [1, 2, 3]) {
      const name = `trib-broker-${id}`;
      const listen = toxiproxyFirstPort + id - 1;
      await toxiproxy.createProxy(name, listen, `${toxiproxyUpstreamHost}:${tc.broker(id).port}`);
      proxies.push(name);
      proxyPort.set(tc.broker(id).port, listen);
    }
    const client = new ClusterClient({
      bootstrap: tc.bootstrap,
      clientId: 'toxic-producer',
      metadataTimeoutMs: 1_000,
      mapAddress: (host, port) => {
        const listen = proxyPort.get(port);
        return listen === undefined ? { host, port } : { host: '127.0.0.1', port: listen };
      },
    });
    clients.push(client);
    return client;
  }

  /** Writes PER_KEY numbered records for each key, one at a time per key, with every proxy dropping answers. */
  async function produceWithDroppedResponses(
    client: ClusterClient,
    topic: string,
    idempotent: boolean,
  ): Promise<ProducerStats> {
    const producer = new Producer(client, {
      acks: 'all',
      idempotent,
      lingerMs: 2,
      retryBackoffMs: 20,
      timeoutMs: 5_000,
      deliveryTimeoutMs: 60_000,
    });
    // Metadata and the producer id come before the faults.
    await producer.send({ topic, key: 'warm-up', value: 'warm-up' });
    for (const proxy of proxies) {
      await toxiproxy.addToxic(proxy, {
        name: 'drop-responses',
        type: 'limit_data',
        stream: 'downstream',
        toxicity: 1,
        attributes: { bytes: RESPONSE_BYTES_PER_CONNECTION },
      });
    }
    try {
      await Promise.all(
        Array.from({ length: KEYS }, async (_, k) => {
          for (let seq = 0; seq < PER_KEY; seq++) {
            await producer.send({ topic, key: `key-${k}`, value: `key-${k}:${seq}` });
          }
        }),
      );
    } finally {
      for (const proxy of proxies) await toxiproxy.removeToxic(proxy, 'drop-responses');
    }
    await producer.close();
    return producer.stats;
  }

  /** Reads every partition up to its high watermark, straight from the brokers. */
  async function readAll(topic: string): Promise<ConsumerRecord[]> {
    const client = new ClusterClient({ bootstrap: tc!.bootstrap, metadataTimeoutMs: 1_000 });
    clients.push(client);
    const admin = new AdminClient(client);
    const partitions = Array.from({ length: PARTITIONS }, (_, partition) => partition);
    const ends = await Promise.all(partitions.map((p) => admin.listOffset(topic, p, 'latest')));
    const consumer = new Consumer(client, { autoOffsetReset: 'earliest', fetchMaxWaitMs: 100 });
    consumer.assign(partitions.map((partition) => ({ topic, partition })));
    const records: ConsumerRecord[] = [];
    await waitFor(
      async () => {
        records.push(...(await consumer.poll(100)));
        return partitions.every((p) => (consumer.position(topic, p) ?? 0) >= ends[p]!);
      },
      { timeoutMs: 20_000, message: `every record of ${topic}` },
    );
    return records.filter((r) => r.key?.toString() !== 'warm-up');
  }

  it(
    'finds no duplicates with idempotence on, though many produce answers were lost',
    { timeout: 120_000 },
    async () => {
      const client = await setup('toxic');
      const stats = await produceWithDroppedResponses(client, 'toxic', true);
      expect(stats.retries).toBeGreaterThan(5);
      expect(stats.producerIdResets).toBe(0);

      const records = await readAll('toxic');
      const values = records.map((r) => r.value!.toString());
      expect(values).toHaveLength(KEYS * PER_KEY);
      expect(new Set(values).size).toBe(KEYS * PER_KEY);
      for (let k = 0; k < KEYS; k++) {
        const seqs = records
          .filter((r) => r.key!.toString() === `key-${k}`)
          .map((r) => Number(r.value!.toString().split(':')[1]));
        expect(seqs).toEqual(Array.from({ length: PER_KEY }, (_, i) => i));
      }
    },
  );

  it('duplicates records without idempotence under the same faults', { timeout: 120_000 }, async () => {
    const client = await setup('toxic-plain');
    const stats = await produceWithDroppedResponses(client, 'toxic-plain', false);
    expect(stats.retries).toBeGreaterThan(5);

    const values = (await readAll('toxic-plain')).map((r) => r.value!.toString());
    expect(new Set(values).size).toBe(KEYS * PER_KEY); // nothing lost...
    expect(values.length).toBeGreaterThan(KEYS * PER_KEY); // ...but retried batches were written twice
  });
});
