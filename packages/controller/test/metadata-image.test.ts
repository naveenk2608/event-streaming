import { describe, expect, it } from 'vitest';
import { MetadataImage, type PartitionRow, type TopicRow } from '@tributary/controller';

const topic = (name: string): TopicRow => ({
  name,
  topicId: `${name}-id`,
  partitionCount: 2,
  replicationFactor: 2,
  config: {},
});
const partition = (t: string, p: number, epoch = 0): PartitionRow => ({
  topic: t,
  partition: p,
  replicas: [1, 2],
  leader: 1,
  leaderEpoch: 0,
  isr: [1, 2],
  partitionEpoch: epoch,
});

function withOrders(): MetadataImage {
  const image = new MetadataImage();
  image.apply({ type: 'LeaderChange', controllerEpoch: 3, controllerId: 1 });
  const ok = image.apply({
    type: 'Batch',
    controllerEpoch: 3,
    ops: [
      {
        op: 'CreateTopic',
        topic: topic('orders'),
        partitions: [partition('orders', 0), partition('orders', 1)],
      },
    ],
  });
  expect(ok).toEqual({ ok: true });
  return image;
}

describe('MetadataImage', () => {
  it('applies a batch completely or not at all', () => {
    const image = withOrders();
    const result = image.apply({
      type: 'Batch',
      controllerEpoch: 3,
      ops: [
        { op: 'UpdatePartition', row: { ...partition('orders', 0, 1), isr: [1] }, expectedEpoch: 0 },
        // Built on a stale partition epoch: the whole batch must fail, including the first op.
        { op: 'UpdatePartition', row: partition('orders', 1, 5), expectedEpoch: 4 },
      ],
    });
    expect(result).toMatchObject({ ok: false, reason: 'conflict' });
    expect(image.partitions.get('orders\u00000')?.isr).toEqual([1, 2]);
  });

  it('checks partition epochs against earlier ops in the same batch', () => {
    const image = withOrders();
    const result = image.apply({
      type: 'Batch',
      controllerEpoch: 3,
      ops: [
        { op: 'UpdatePartition', row: partition('orders', 0, 1), expectedEpoch: 0 },
        { op: 'UpdatePartition', row: partition('orders', 0, 2), expectedEpoch: 1 },
      ],
    });
    expect(result.ok).toBe(true);
    expect(image.partitions.get('orders\u00000')?.partitionEpoch).toBe(2);
  });

  it('refuses commands from a controller epoch older than the newest leader change', () => {
    const image = withOrders();
    image.apply({ type: 'LeaderChange', controllerEpoch: 4, controllerId: 2 });
    expect(image.apply({ type: 'AllocateProducerIds', controllerEpoch: 3, count: 1 })).toMatchObject({
      ok: false,
      reason: 'staleEpoch',
      currentEpoch: 4,
    });
    expect(
      image.apply({ type: 'Batch', controllerEpoch: 3, ops: [{ op: 'DeleteTopic', name: 'orders' }] }).ok,
    ).toBe(false);
    expect(image.topics.has('orders')).toBe(true);
  });

  it('refuses a topic that already exists', () => {
    const image = withOrders();
    expect(
      image.apply({
        type: 'Batch',
        controllerEpoch: 3,
        ops: [{ op: 'CreateTopic', topic: topic('orders'), partitions: [partition('orders', 0)] }],
      }),
    ).toMatchObject({ ok: false, reason: 'topicExists' });
  });

  it('hands out increasing producer ids and keeps offsets until the topic is deleted', () => {
    const image = withOrders();
    expect(image.apply({ type: 'AllocateProducerIds', controllerEpoch: 3, count: 1 })).toEqual({
      ok: true,
      value: 1,
    });
    expect(image.apply({ type: 'AllocateProducerIds', controllerEpoch: 3, count: 1 })).toEqual({
      ok: true,
      value: 2,
    });
    image.apply({
      type: 'CommitOffsets',
      controllerEpoch: 3,
      groupId: 'g',
      offsets: [{ topic: 'orders', partition: 1, offset: 9, metadata: null }],
    });
    expect(image.fetchOffsets('g', [{ topic: 'orders', partition: 1 }])[0]?.offset).toBe(9);
    expect(image.fetchOffsets('g', [{ topic: 'orders', partition: 0 }])[0]?.offset).toBe(-1);
    expect(image.groupIds()).toEqual(['g']);
    image.apply({ type: 'Batch', controllerEpoch: 3, ops: [{ op: 'DeleteTopic', name: 'orders' }] });
    expect(image.partitions.size).toBe(0);
    expect(image.fetchOffsets('g', null)).toEqual([]);
  });

  it('round-trips through a snapshot', () => {
    const image = withOrders();
    image.apply({ type: 'RegisterBroker', broker: { brokerId: 1, host: 'a', port: 1 } });
    image.apply({ type: 'GroupGeneration', controllerEpoch: 3, groupId: 'g', generation: 4 });
    image.apply({ type: 'AllocateProducerIds', controllerEpoch: 3, count: 5 });
    const copy = new MetadataImage();
    copy.restore(JSON.parse(JSON.stringify(image.snapshot())));
    expect(copy.snapshot()).toEqual(image.snapshot());
    expect(copy.generations.get('g')).toBe(4);
    copy.restore(undefined);
    expect(copy.topics.size).toBe(0);
    expect(copy.controllerEpoch).toBe(0);
  });
});
