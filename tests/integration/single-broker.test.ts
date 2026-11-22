import { Writable } from 'node:stream';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import { AdminClient, BrokerConnection, ClusterClient, Consumer, Producer } from '@tributary/client';
import { run } from '@tributary/cli';
import {
  ApiKey,
  CONSUMER_REPLICA_ID,
  decodeFetchResponse,
  decodeProduceResponse,
  encodeFetchRequest,
  encodeProduceRequest,
  encodeRecordBatchSync,
  ErrorCode,
  ProtocolError,
  scanBatches,
} from '@tributary/protocol';
import { startSingleBroker, type RunningBroker } from '../helpers/single-broker.js';

function capture(): { stream: Writable; text: () => string } {
  const chunks: string[] = [];
  return {
    stream: new Writable({
      write(chunk: Buffer, _enc, cb) {
        chunks.push(chunk.toString());
        cb();
      },
    }),
    text: () => chunks.join(''),
  };
}

describe('single broker over TCP', () => {
  let node: RunningBroker;
  let cluster: ClusterClient;
  let admin: AdminClient;

  beforeEach(async () => {
    node = await startSingleBroker();
    cluster = new ClusterClient({ bootstrap: node.bootstrap, clientId: 'test' });
    admin = new AdminClient(cluster);
  });
  afterEach(async () => {
    await cluster.close();
    await node.stop();
  });

  it('round-trips records through the trib CLI', async () => {
    const env = { TRIB_BOOTSTRAP: node.bootstrap };
    const io = () => ({ out: capture(), err: capture() });
    const runCli = async (args: string[]) => {
      const { out, err } = io();
      const code = await run(args, { stdout: out.stream, stderr: err.stream, env });
      return { code, stdout: out.text(), stderr: err.text() };
    };

    expect(
      await runCli(['topics', 'create', 'orders', '--partitions', '3', '--replication-factor', '1']),
    ).toMatchObject({
      code: 0,
      stdout: 'Created topic orders with 3 partition(s)\n',
    });
    const described = await runCli(['topics', 'describe', 'orders']);
    expect(described.code).toBe(0);
    expect(described.stdout).toContain('Topic: orders\tPartitions: 3');
    expect(described.stdout).toContain('Partition: 2\tLeader: 1\tEpoch: 0\tReplicas: 1\tIsr: 1');

    const produced = await runCli([
      'produce',
      'orders',
      '--key',
      'user-42',
      '--value',
      '{"total":1299}',
      '-H',
      'source=cli',
    ]);
    expect(produced.code).toBe(0);
    expect(produced.stdout).toMatch(/^orders-\d@0\n$/);
    await runCli(['produce', 'orders', '--key', 'user-42', '--value', '{"total":5}']);

    const consumed = await runCli([
      'consume',
      'orders',
      '--from',
      'earliest',
      '--max-messages',
      '2',
      '--format',
      'json',
    ]);
    expect(consumed.code).toBe(0);
    const lines = consumed.stdout
      .trim()
      .split('\n')
      .map((l) => JSON.parse(l) as Record<string, unknown>);
    expect(lines.map((l) => [l.key, l.value, l.offset])).toEqual([
      ['user-42', '{"total":1299}', 0],
      ['user-42', '{"total":5}', 1],
    ]);
    expect(lines[0]?.headers).toEqual({ source: 'cli' });

    expect((await runCli(['topics', 'list'])).stdout).toBe('orders\n');
    const missing = await runCli(['topics', 'describe', 'nope']);
    expect(missing.code).toBe(1);
    expect(missing.stderr).toContain('UNKNOWN_TOPIC_OR_PARTITION');
  });

  it('keeps per-key order across 100,000 records on a 3-partition topic', { timeout: 300_000 }, async () => {
    await admin.createTopic({ name: 'ordered', partitions: 3, replicationFactor: 1 });
    const producer = new Producer(cluster, { acks: 1 });
    const KEYS = 100;
    const TOTAL = 100_000;
    const WINDOW = 2_000;
    for (let start = 0; start < TOTAL; start += WINDOW) {
      const sends = [];
      for (let i = start; i < start + WINDOW; i++) {
        const key = `key-${i % KEYS}`;
        sends.push(producer.send({ topic: 'ordered', key, value: String(Math.floor(i / KEYS)) }));
      }
      await Promise.all(sends);
    }

    const consumer = new Consumer(cluster, { autoOffsetReset: 'earliest' });
    consumer.assign([0, 1, 2].map((partition) => ({ topic: 'ordered', partition })));
    const nextSeq = new Map<string, number>();
    const partitionOfKey = new Map<string, number>();
    let received = 0;
    while (received < TOTAL) {
      for (const r of await consumer.poll(1000)) {
        const key = r.key!.toString();
        const seq = Number(r.value!.toString());
        expect(seq).toBe(nextSeq.get(key) ?? 0);
        nextSeq.set(key, seq + 1);
        const p = partitionOfKey.get(key);
        if (p === undefined) partitionOfKey.set(key, r.partition);
        else expect(r.partition).toBe(p);
        received += 1;
      }
    }
    expect(received).toBe(TOTAL);
    expect([...nextSeq.values()].every((n) => n === TOTAL / KEYS)).toBe(true);
    expect(new Set(partitionOfKey.values()).size).toBe(3);
  });

  describe('long-poll fetch', () => {
    const fetchBody = (fetchOffset: number, maxWaitMs: number) =>
      encodeFetchRequest({
        replicaId: CONSUMER_REPLICA_ID,
        maxWaitMs,
        minBytes: 1,
        maxBytes: 1 << 20,
        topics: [
          {
            topic: 'poll',
            partitions: [{ partition: 0, currentLeaderEpoch: -1, fetchOffset, partitionMaxBytes: 1 << 20 }],
          },
        ],
      });

    it('answers an idle fetch after maxWaitMs with no records', async () => {
      await admin.createTopic({ name: 'poll', partitions: 1, replicationFactor: 1 });
      const conn = await cluster.connectionTo(1);
      const start = performance.now();
      const res = decodeFetchResponse(await conn.request(ApiKey.Fetch, fetchBody(0, 600)));
      const elapsed = performance.now() - start;
      expect(elapsed).toBeGreaterThanOrEqual(580);
      expect(elapsed).toBeLessThan(3_000);
      expect(res.topics[0]?.partitions[0]).toMatchObject({ errorCode: ErrorCode.NONE, highWatermark: 0 });
      expect(res.topics[0]?.partitions[0]?.records.length).toBe(0);
    });

    it('answers a waiting fetch as soon as data arrives', async () => {
      await admin.createTopic({ name: 'poll', partitions: 1, replicationFactor: 1 });
      const fetchConn = await BrokerConnection.connect({
        host: '127.0.0.1',
        port: node.broker.port,
        clientId: 'f',
      });
      try {
        const start = performance.now();
        const pending = fetchConn.request(ApiKey.Fetch, fetchBody(0, 10_000));
        setTimeout(() => {
          void new Producer(cluster, { acks: 1 }).send({ topic: 'poll', key: 'k', value: 'hello' });
        }, 200);
        const res = decodeFetchResponse(await pending);
        const elapsed = performance.now() - start;
        expect(elapsed).toBeGreaterThanOrEqual(150);
        expect(elapsed).toBeLessThan(3_000);
        const records = res.topics[0]?.partitions[0]?.records ?? Buffer.alloc(0);
        expect([...scanBatches(records)]).toHaveLength(1);
      } finally {
        fetchConn.close();
      }
    });
  });

  describe('errors', () => {
    it('reports unknown topics, existing topics and impossible replication factors', async () => {
      await admin.createTopic({ name: 'dup', partitions: 1, replicationFactor: 1 });
      const results = await admin.createTopics([
        { name: 'dup', partitions: 1, replicationFactor: 1 },
        { name: 'rf3', partitions: 1, replicationFactor: 3 },
        { name: 'badcfg', partitions: 1, replicationFactor: 1, config: { 'no.such.setting': 1 } },
      ]);
      expect(results.map((r) => [r.name, r.errorCode])).toEqual([
        ['dup', ErrorCode.TOPIC_ALREADY_EXISTS],
        ['rf3', ErrorCode.INVALID_REQUEST],
        ['badcfg', ErrorCode.INVALID_REQUEST],
      ]);
      expect(results[1]?.errorMessage).toMatch(/Replication factor 3/);
      await expect(new Producer(cluster).send({ topic: 'nope', value: 'x' })).rejects.toThrow(ProtocolError);
    });

    it('rejects a corrupt batch with CORRUPT_MESSAGE and accepts acks=0 without a response', async () => {
      await admin.createTopic({ name: 'c', partitions: 1, replicationFactor: 1 });
      const conn = await cluster.connectionTo(1);
      const batch = encodeRecordBatchSync([{ key: null, value: Buffer.from('v') }]);
      batch[batch.length - 1] = (batch[batch.length - 1] as number) ^ 0xff;
      const res = decodeProduceResponse(
        await conn.request(
          ApiKey.Produce,
          encodeProduceRequest({
            acks: 1,
            timeoutMs: 1000,
            topics: [{ topic: 'c', partitions: [{ partition: 0, records: batch }] }],
          }),
        ),
      );
      expect(res.topics[0]?.partitions[0]?.errorCode).toBe(ErrorCode.CORRUPT_MESSAGE);

      const zero = new Producer(cluster, { acks: 0 });
      expect((await zero.send({ topic: 'c', value: 'fire-and-forget' })).offset).toBe(-1);
      // acks=0 gets no answer, so the append lands asynchronously; wait for it to become visible.
      await waitFor(async () => (await admin.listOffset('c', 0, 'latest')) === 1, {
        message: 'acks=0 record',
      });
    });

    it('returns OFFSET_OUT_OF_RANGE past the log end, which the consumer resets', async () => {
      await admin.createTopic({ name: 'oor', partitions: 1, replicationFactor: 1 });
      await new Producer(cluster).send({ topic: 'oor', value: 'only' });
      const consumer = new Consumer(cluster, { autoOffsetReset: 'earliest' });
      consumer.assign([{ topic: 'oor', partition: 0 }]);
      consumer.seek('oor', 0, 50);
      expect(await consumer.poll(100)).toEqual([]);
      expect(consumer.position('oor', 0)).toBe(0);
      const records = await consumer.poll(100);
      expect(records.map((r) => r.value?.toString())).toEqual(['only']);
    });

    it('lists the earliest and latest offsets and deletes topics', async () => {
      await admin.createTopic({ name: 'offsets', partitions: 1, replicationFactor: 1 });
      const producer = new Producer(cluster);
      for (let i = 0; i < 5; i++) await producer.send({ topic: 'offsets', value: String(i) });
      expect(await admin.listOffset('offsets', 0, 'earliest')).toBe(0);
      expect(await admin.listOffset('offsets', 0, 'latest')).toBe(5);
      const [deleted] = await admin.deleteTopics(['offsets']);
      expect(deleted?.errorCode).toBe(ErrorCode.NONE);
      expect((await admin.describeTopics(['offsets']))[0]?.errorCode).toBe(
        ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
      );
    });
  });

  it('keeps topics and data across a broker restart', async () => {
    await admin.createTopic({ name: 'durable', partitions: 2, replicationFactor: 1 });
    const producer = new Producer(cluster);
    await producer.send({ topic: 'durable', key: 'a', value: 'before restart', partition: 1 });
    await cluster.close();
    await node.broker.stop();

    const { Broker } = await import('@tributary/broker');
    const restarted = await Broker.start({ brokerId: 1, port: 0, dataDir: node.dataDir });
    node = { ...node, broker: restarted, bootstrap: `127.0.0.1:${restarted.port}` };
    cluster = new ClusterClient({ bootstrap: node.bootstrap });
    admin = new AdminClient(cluster);
    const consumer = new Consumer(cluster, { autoOffsetReset: 'earliest' });
    consumer.assign([{ topic: 'durable', partition: 1 }]);
    const records = await consumer.poll(100);
    expect(records.map((r) => r.value?.toString())).toEqual(['before restart']);
  });
});
