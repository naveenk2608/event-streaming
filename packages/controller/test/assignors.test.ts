import fc from 'fast-check';
import { describe, expect, it } from 'vitest';
import { assignPartitions, type AssignorName } from '@tributary/controller';

const counts = (entries: Record<string, number>) => new Map(Object.entries(entries));

describe('assignPartitions', () => {
  it('range: three consumers split six partitions two each, in contiguous ranges', () => {
    const members = ['c', 'a', 'b'].map((memberId) => ({ memberId, topics: ['orders'] }));
    const result = assignPartitions('range', members, counts({ orders: 6 }));
    expect(Object.fromEntries(result)).toEqual({
      a: [{ topic: 'orders', partitions: [0, 1] }],
      b: [{ topic: 'orders', partitions: [2, 3] }],
      c: [{ topic: 'orders', partitions: [4, 5] }],
    });
  });

  it('range: the first members take the remainder, per topic', () => {
    const members = ['a', 'b'].map((memberId) => ({ memberId, topics: ['t1', 't2'] }));
    const result = assignPartitions('range', members, counts({ t1: 3, t2: 3 }));
    expect(result.get('a')).toEqual([
      { topic: 't1', partitions: [0, 1] },
      { topic: 't2', partitions: [0, 1] },
    ]);
    expect(result.get('b')).toEqual([
      { topic: 't1', partitions: [2] },
      { topic: 't2', partitions: [2] },
    ]);
  });

  it('roundrobin: deals partitions across topics in turn', () => {
    const members = ['a', 'b'].map((memberId) => ({ memberId, topics: ['t1', 't2'] }));
    const result = assignPartitions('roundrobin', members, counts({ t1: 3, t2: 3 }));
    expect(result.get('a')).toEqual([
      { topic: 't1', partitions: [0, 2] },
      { topic: 't2', partitions: [1] },
    ]);
    expect(result.get('b')).toEqual([
      { topic: 't1', partitions: [1] },
      { topic: 't2', partitions: [0, 2] },
    ]);
  });

  it('only gives members partitions of topics they subscribe to, and ignores unknown topics', () => {
    const members = [
      { memberId: 'a', topics: ['t1'] },
      { memberId: 'b', topics: ['t1', 't2', 'missing'] },
    ];
    for (const assignor of ['range', 'roundrobin'] as const) {
      const result = assignPartitions(assignor, members, counts({ t1: 2, t2: 2 }));
      expect(result.get('a')!.every((x) => x.topic === 't1')).toBe(true);
      expect(result.get('b')!.find((x) => x.topic === 't2')?.partitions).toEqual([0, 1]);
    }
  });

  it('assigns every partition exactly once, balanced within one, for any group', () => {
    fc.assert(
      fc.property(
        fc.constantFrom<AssignorName>('range', 'roundrobin'),
        fc.integer({ min: 1, max: 8 }),
        fc.integer({ min: 1, max: 40 }),
        (assignor, memberCount, partitions) => {
          const members = Array.from({ length: memberCount }, (_, i) => ({
            memberId: `m${i}`,
            topics: ['t'],
          }));
          const result = assignPartitions(assignor, members, counts({ t: partitions }));
          const all = [...result.values()]
            .flatMap((a) => a.flatMap((x) => x.partitions))
            .sort((x, y) => x - y);
          expect(all).toEqual(Array.from({ length: partitions }, (_, i) => i));
          const sizes = [...result.values()].map((a) => a.reduce((n, x) => n + x.partitions.length, 0));
          expect(Math.max(...sizes) - Math.min(...sizes)).toBeLessThanOrEqual(1);
        },
      ),
    );
  });
});
