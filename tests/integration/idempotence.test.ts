import { afterEach, describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import { AdminClient, ClusterClient } from '@tributary/client';
import {
  ApiKey,
  decodeJson,
  decodeProduceResponse,
  encodeJson,
  encodeProduceRequest,
  encodeRecordBatchSync,
  ErrorCode,
  initProducerIdResponseSchema,
} from '@tributary/protocol';
import { startCluster, type TestCluster } from '../helpers/cluster.js';

describe('idempotent produce on the broker', () => {
  let tc: TestCluster | undefined;
  let client: ClusterClient | undefined;
  afterEach(async () => {
    await client?.close();
    client = undefined;
    await tc?.stop();
    tc = undefined;
  });

  async function setup(brokers: number, replicationFactor: number): Promise<ClusterClient> {
    tc = await startCluster({ brokers });
    client = new ClusterClient({ bootstrap: tc.bootstrap, metadataTimeoutMs: 1_000 });
    await new AdminClient(client).createTopic({ name: 'idem', partitions: 1, replicationFactor });
    await tc.waitForTopic('idem', 1);
    return client;
  }

  async function initProducerId(c: ClusterClient): Promise<{ producerId: number; producerEpoch: number }> {
    const res = decodeJson(
      initProducerIdResponseSchema,
      await c.sendToController(ApiKey.InitProducerId, encodeJson({ transactionalId: null })),
      'InitProducerId response',
    );
    expect(res.errorCode).toBe(ErrorCode.NONE);
    return res;
  }

  /** Sends one batch to the current leader of idem-0 and returns the partition result. */
  async function produce(c: ClusterClient, producerId: number, baseSequence: number, values: string[]) {
    const batch = encodeRecordBatchSync(
      values.map((v) => ({ key: null, value: Buffer.from(v) })),
      { producerId, producerEpoch: 0, baseSequence },
    );
    const leader = (await c.partition('idem', 0)).leader;
    const body = encodeProduceRequest({
      acks: -1,
      timeoutMs: 10_000,
      topics: [{ topic: 'idem', partitions: [{ partition: 0, records: batch }] }],
    });
    const res = decodeProduceResponse(await c.send(leader, ApiKey.Produce, body, { timeoutMs: 15_000 }));
    return res.topics[0]!.partitions[0]!;
  }

  it('hands out a new producer id every time', async () => {
    const c = await setup(1, 1);
    const a = await initProducerId(c);
    const b = await initProducerId(c);
    expect(a.producerEpoch).toBe(0);
    expect(a.producerId).toBeGreaterThan(0);
    expect(b.producerId).not.toBe(a.producerId);
  });

  it('answers a resent batch with its original offset and rejects a sequence gap', async () => {
    const c = await setup(1, 1);
    const { producerId } = await initProducerId(c);
    const first = await produce(c, producerId, 0, ['a', 'b']);
    expect(first).toMatchObject({ errorCode: ErrorCode.NONE, baseOffset: 0 });
    expect(await produce(c, producerId, 0, ['a', 'b'])).toMatchObject({
      errorCode: ErrorCode.NONE,
      baseOffset: 0,
    });
    expect(await produce(c, producerId, 2, ['c'])).toMatchObject({
      errorCode: ErrorCode.NONE,
      baseOffset: 2,
    });
    expect((await produce(c, producerId, 9, ['gap'])).errorCode).toBe(ErrorCode.OUT_OF_ORDER_SEQUENCE);
    expect(await new AdminClient(c).listOffset('idem', 0, 'latest')).toBe(3);
  });

  it('recognises a resent batch on the new leader after the old one dies', async () => {
    const c = await setup(3, 3);
    const { producerId } = await initProducerId(c);
    expect(await produce(c, producerId, 0, ['x', 'y', 'z'])).toMatchObject({
      errorCode: ErrorCode.NONE,
      baseOffset: 0,
    });
    const oldLeader = (await c.partition('idem', 0)).leader;
    await tc!.killBroker(oldLeader);
    await waitFor(
      async () => {
        const leader = (await c.refreshMetadata()).topics.find((t) => t.name === 'idem')?.partitions[0]
          ?.leader;
        return leader !== undefined && leader >= 0 && leader !== oldLeader;
      },
      { timeoutMs: 30_000, message: 'a new leader for idem-0' },
    );
    // The follower applied the replicated batch to its producer state, so the retry is not appended twice.
    expect(await produce(c, producerId, 0, ['x', 'y', 'z'])).toMatchObject({
      errorCode: ErrorCode.NONE,
      baseOffset: 0,
    });
    expect(await produce(c, producerId, 3, ['next'])).toMatchObject({
      errorCode: ErrorCode.NONE,
      baseOffset: 3,
    });
  });
});
