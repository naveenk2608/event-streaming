/** API keys from docs/PLAN.md ("Wire protocol"). Every API is at version 0 for now. */
export const ApiKey = {
  Produce: 0,
  Fetch: 1,
  ListOffsets: 2,
  Metadata: 3,
  CreateTopics: 4,
  DeleteTopics: 5,
  FindCoordinator: 6,
  JoinGroup: 7,
  Heartbeat: 8,
  LeaveGroup: 9,
  OffsetCommit: 10,
  OffsetFetch: 11,
  LeaderAndIsr: 12,
  UpdateMetadata: 13,
  AlterPartition: 14,
  OffsetsForLeaderEpoch: 15,
  InitProducerId: 16,
  DescribeGroups: 17,
  RaftVote: 18,
  RaftAppend: 19,
  RaftInstallSnapshot: 20,
  BrokerHeartbeat: 21,
} as const;
export type ApiKey = (typeof ApiKey)[keyof typeof ApiKey];

const NAMES = Object.fromEntries(Object.entries(ApiKey).map(([name, key]) => [key, name])) as Record<
  number,
  string
>;

export function apiKeyName(key: number): string {
  return NAMES[key] ?? `Unknown(${key})`;
}

export function isApiKey(key: number): key is ApiKey {
  return key in NAMES;
}

/** Produce and Fetch carry hand-written binary bodies; every other API carries JSON validated by zod. */
export function isBinaryApi(key: number): boolean {
  return key === ApiKey.Produce || key === ApiKey.Fetch;
}
