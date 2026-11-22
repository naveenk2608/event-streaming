/**
 * Round-robin replica assignment (docs/PLAN.md, "Topic creation and assignment"): the sorted broker list is
 * rotated by a random start per topic, partition p takes the next `replicationFactor` brokers from position
 * p, and the first of them is the preferred leader.
 */
export function assignReplicas(
  brokerIds: readonly number[],
  partitions: number,
  replicationFactor: number,
  random: () => number = Math.random,
): number[][] {
  const brokers = [...brokerIds].sort((a, b) => a - b);
  const n = brokers.length;
  if (replicationFactor > n) {
    throw new RangeError(`Replication factor ${replicationFactor} is larger than the ${n} live broker(s)`);
  }
  const start = Math.floor(random() * n);
  return Array.from({ length: partitions }, (_, p) =>
    Array.from({ length: replicationFactor }, (_, i) => brokers[(start + p + i) % n] as number),
  );
}
