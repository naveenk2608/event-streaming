/** Shapes served by the admin API (packages/admin-api). */

export interface Broker {
  brokerId: number;
  host: string;
  port: number;
  controller: boolean;
  live: boolean;
}

export interface ClusterSummary {
  controllerId: number;
  controllerEpoch: number;
  brokers: Broker[];
  topics: number;
  partitions: number;
  underReplicated: number;
  offline: number;
}

export interface Topic {
  name: string;
  partitions: number;
  replicationFactor: number;
  config: Record<string, unknown>;
  underReplicated: number;
  offline: number;
  placement: Placement[];
}

export interface Placement {
  partition: number;
  leader: number;
  replicas: number[];
  isr: number[];
}

export interface Partition {
  partition: number;
  leader: number;
  leaderEpoch: number;
  replicas: number[];
  isr: number[];
  logStartOffset: number | null;
  highWatermark: number | null;
}

export interface GroupMember {
  memberId: string;
  clientId: string;
  assignment: { topic: string; partitions: number[] }[];
}

export interface Group {
  groupId: string;
  state: string;
  generation: number;
  members: GroupMember[];
}

export interface GroupLag {
  topic: string;
  partition: number;
  committed: number;
  highWatermark: number;
  lag: number;
}

export type DecodedBytes =
  | { encoding: 'json'; data: unknown }
  | { encoding: 'utf8'; data: string }
  | { encoding: 'base64'; data: string };

export interface Message {
  partition: number;
  offset: number;
  timestamp: number;
  key: DecodedBytes | null;
  value: DecodedBytes | null;
  headers: { key: string; value: DecodedBytes | null }[];
}

export interface RecordMetadata {
  topic: string;
  partition: number;
  offset: number;
}

export interface Snapshot {
  at: number;
  cluster: ClusterSummary;
  topics: Topic[];
  groups: Group[];
}
