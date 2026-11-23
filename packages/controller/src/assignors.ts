import type { GroupAssignment } from '@tributary/protocol';

export type AssignorName = 'range' | 'roundrobin';

export interface AssignorMember {
  memberId: string;
  topics: readonly string[];
}

/**
 * Server-side partition assignment for consumer groups (docs/PLAN.md, "Consumer groups"). Members are
 * sorted by id so every coordinator computes the same answer.
 *
 * - range: per topic, partitions are split into contiguous ranges; the first `count % members` members get
 *   one extra partition.
 * - roundrobin: every subscribed partition, sorted by topic then partition, is dealt in turn to the next
 *   member subscribed to that topic.
 */
export function assignPartitions(
  assignor: AssignorName,
  members: readonly AssignorMember[],
  partitionCounts: ReadonlyMap<string, number>,
): Map<string, GroupAssignment> {
  const sorted = [...members].sort((a, b) =>
    a.memberId < b.memberId ? -1 : a.memberId > b.memberId ? 1 : 0,
  );
  const result = new Map<string, Map<string, number[]>>(sorted.map((m) => [m.memberId, new Map()]));
  const give = (memberId: string, topic: string, partition: number): void => {
    const byTopic = result.get(memberId) as Map<string, number[]>;
    byTopic.set(topic, [...(byTopic.get(topic) ?? []), partition]);
  };
  const topics = [...new Set(sorted.flatMap((m) => m.topics))].filter((t) => partitionCounts.has(t)).sort();

  if (assignor === 'range') {
    for (const topic of topics) {
      const subscribers = sorted.filter((m) => m.topics.includes(topic));
      const count = partitionCounts.get(topic) as number;
      const per = Math.floor(count / subscribers.length);
      const extra = count % subscribers.length;
      let next = 0;
      subscribers.forEach((m, i) => {
        const n = per + (i < extra ? 1 : 0);
        for (let k = 0; k < n; k++) give(m.memberId, topic, next++);
      });
    }
  } else {
    let cursor = 0;
    for (const topic of topics) {
      const count = partitionCounts.get(topic) as number;
      for (let p = 0; p < count; p++) {
        // Deal to the next member (in id order) that subscribes to this topic.
        for (let tries = 0; tries < sorted.length; tries++) {
          const m = sorted[cursor % sorted.length] as AssignorMember;
          cursor += 1;
          if (m.topics.includes(topic)) {
            give(m.memberId, topic, p);
            break;
          }
        }
      }
    }
  }

  return new Map(
    [...result].map(([memberId, byTopic]) => [
      memberId,
      [...byTopic]
        .map(([topic, partitions]) => ({ topic, partitions }))
        .sort((a, b) => (a.topic < b.topic ? -1 : 1)),
    ]),
  );
}
