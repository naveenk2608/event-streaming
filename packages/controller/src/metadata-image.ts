import type { BrokerInfo } from '@tributary/protocol';
import type { ClusterState, PartitionRow, TopicRow } from './metadata-store.js';

export interface OffsetRecord {
  topic: string;
  partition: number;
  offset: number;
  metadata: string | null;
}

/** One metadata change inside a Batch; a batch applies all of its ops or none. */
export type MetadataOp =
  | { op: 'CreateTopic'; topic: TopicRow; partitions: PartitionRow[] }
  | { op: 'DeleteTopic'; name: string }
  | { op: 'UpdatePartition'; row: PartitionRow; expectedEpoch: number };

/**
 * The commands in the controller quorum's Raft log. Every command except RegisterBroker carries the
 * controller epoch (the Raft term) of the controller that proposed it, and is refused when the image has
 * already seen a newer epoch.
 */
export type MetadataCommand =
  | { type: 'LeaderChange'; controllerEpoch: number; controllerId: number }
  | { type: 'RegisterBroker'; broker: BrokerInfo }
  | { type: 'Batch'; controllerEpoch: number; ops: MetadataOp[] }
  | { type: 'CommitOffsets'; controllerEpoch: number; groupId: string; offsets: OffsetRecord[] }
  | { type: 'GroupGeneration'; controllerEpoch: number; groupId: string; generation: number }
  | { type: 'AllocateProducerIds'; controllerEpoch: number; count: number };

export type ApplyResult =
  | { ok: true; value?: number }
  | {
      ok: false;
      reason: 'staleEpoch' | 'conflict' | 'topicExists' | 'invalid';
      message: string;
      currentEpoch?: number;
    };

/** The image as plain JSON: what a Raft snapshot holds. */
export interface MetadataSnapshot {
  controllerEpoch: number;
  controllerId: number;
  nextProducerId: number;
  brokers: BrokerInfo[];
  topics: TopicRow[];
  partitions: PartitionRow[];
  offsets: Array<{ groupId: string; offsets: OffsetRecord[] }>;
  generations: Array<{ groupId: string; generation: number }>;
}

const pkey = (topic: string, partition: number): string => `${topic}\u0000${partition}`;

/**
 * The cluster metadata as a deterministic state machine over the controller quorum's Raft log: brokers,
 * topics, partitions, committed offsets, group generations and the producer-id counter. Every voter
 * applies the same committed commands in the same order, so every voter holds the same image, and the one
 * that becomes controller starts from it instead of from PostgreSQL.
 */
export class MetadataImage {
  controllerEpoch = 0;
  controllerId = -1;
  nextProducerId = 1;
  readonly brokers = new Map<number, BrokerInfo>();
  readonly topics = new Map<string, TopicRow>();
  readonly partitions = new Map<string, PartitionRow>();
  readonly offsets = new Map<string, Map<string, OffsetRecord>>();
  readonly generations = new Map<string, number>();

  apply(command: MetadataCommand): ApplyResult {
    if (command.type === 'RegisterBroker') {
      this.brokers.set(command.broker.brokerId, { ...command.broker });
      return { ok: true };
    }
    if (command.controllerEpoch < this.controllerEpoch) {
      return {
        ok: false,
        reason: 'staleEpoch',
        message: `Controller epoch ${command.controllerEpoch} is stale; the quorum has ${this.controllerEpoch}`,
        currentEpoch: this.controllerEpoch,
      };
    }
    switch (command.type) {
      case 'LeaderChange':
        this.controllerEpoch = command.controllerEpoch;
        this.controllerId = command.controllerId;
        return { ok: true };
      case 'Batch':
        return this.applyBatch(command.ops);
      case 'CommitOffsets': {
        let group = this.offsets.get(command.groupId);
        if (!group) {
          group = new Map();
          this.offsets.set(command.groupId, group);
        }
        for (const o of command.offsets) group.set(pkey(o.topic, o.partition), { ...o });
        return { ok: true };
      }
      case 'GroupGeneration':
        this.generations.set(
          command.groupId,
          Math.max(this.generations.get(command.groupId) ?? 0, command.generation),
        );
        return { ok: true };
      case 'AllocateProducerIds': {
        const first = this.nextProducerId;
        this.nextProducerId += Math.max(1, command.count);
        return { ok: true, value: first };
      }
      default:
        return { ok: false, reason: 'invalid', message: 'Unknown metadata command' };
    }
  }

  /** Validates every op against the current image first, so a batch applies completely or not at all. */
  private applyBatch(ops: MetadataOp[]): ApplyResult {
    const topics = new Set(this.topics.keys());
    const epochs = new Map<string, number>();
    const epochOf = (k: string): number | undefined =>
      epochs.has(k) ? epochs.get(k) : this.partitions.get(k)?.partitionEpoch;
    for (const op of ops) {
      if (op.op === 'CreateTopic') {
        if (topics.has(op.topic.name)) {
          return { ok: false, reason: 'topicExists', message: `Topic ${op.topic.name} already exists` };
        }
        topics.add(op.topic.name);
        for (const p of op.partitions) epochs.set(pkey(p.topic, p.partition), p.partitionEpoch);
      } else if (op.op === 'DeleteTopic') {
        topics.delete(op.name);
      } else {
        const k = pkey(op.row.topic, op.row.partition);
        const current = topics.has(op.row.topic) ? epochOf(k) : undefined;
        if (current !== op.expectedEpoch) {
          return {
            ok: false,
            reason: 'conflict',
            message: `Partition epoch of ${op.row.topic}-${op.row.partition} is ${current ?? 'missing'}, not ${op.expectedEpoch}`,
          };
        }
        epochs.set(k, op.row.partitionEpoch);
      }
    }
    for (const op of ops) {
      if (op.op === 'CreateTopic') {
        this.topics.set(op.topic.name, structuredClone(op.topic));
        for (const p of op.partitions) this.partitions.set(pkey(p.topic, p.partition), structuredClone(p));
      } else if (op.op === 'DeleteTopic') {
        this.topics.delete(op.name);
        for (const [k, p] of this.partitions) if (p.topic === op.name) this.partitions.delete(k);
        for (const group of this.offsets.values()) {
          for (const [k, o] of group) if (o.topic === op.name) group.delete(k);
        }
      } else {
        this.partitions.set(pkey(op.row.topic, op.row.partition), structuredClone(op.row));
      }
    }
    return { ok: true };
  }

  clusterState(): ClusterState {
    return {
      topics: [...this.topics.values()]
        .sort((a, b) => a.name.localeCompare(b.name))
        .map((t) => structuredClone(t)),
      partitions: [...this.partitions.values()]
        .sort((a, b) => a.topic.localeCompare(b.topic) || a.partition - b.partition)
        .map((p) => structuredClone(p)),
    };
  }

  brokerList(): BrokerInfo[] {
    return [...this.brokers.values()].sort((a, b) => a.brokerId - b.brokerId).map((b) => ({ ...b }));
  }

  fetchOffsets(
    groupId: string,
    partitions: readonly { topic: string; partition: number }[] | null,
  ): OffsetRecord[] {
    const group = this.offsets.get(groupId) ?? new Map<string, OffsetRecord>();
    if (partitions === null) {
      return [...group.values()]
        .sort((a, b) => a.topic.localeCompare(b.topic) || a.partition - b.partition)
        .map((o) => ({ ...o }));
    }
    return partitions.map((p) => {
      const o = group.get(pkey(p.topic, p.partition));
      return o ? { ...o } : { topic: p.topic, partition: p.partition, offset: -1, metadata: null };
    });
  }

  groupIds(): string[] {
    return [...this.offsets.entries()]
      .filter(([, g]) => g.size > 0)
      .map(([id]) => id)
      .sort();
  }

  snapshot(): MetadataSnapshot {
    return {
      controllerEpoch: this.controllerEpoch,
      controllerId: this.controllerId,
      nextProducerId: this.nextProducerId,
      brokers: this.brokerList(),
      ...this.clusterState(),
      offsets: [...this.offsets].map(([groupId, g]) => ({
        groupId,
        offsets: [...g.values()].map((o) => ({ ...o })),
      })),
      generations: [...this.generations].map(([groupId, generation]) => ({ groupId, generation })),
    };
  }

  /** Replaces the whole image; undefined resets it to an empty cluster. */
  restore(data: MetadataSnapshot | undefined): void {
    this.controllerEpoch = data?.controllerEpoch ?? 0;
    this.controllerId = data?.controllerId ?? -1;
    this.nextProducerId = data?.nextProducerId ?? 1;
    this.brokers.clear();
    this.topics.clear();
    this.partitions.clear();
    this.offsets.clear();
    this.generations.clear();
    if (!data) return;
    for (const b of data.brokers) this.brokers.set(b.brokerId, { ...b });
    for (const t of data.topics) this.topics.set(t.name, structuredClone(t));
    for (const p of data.partitions) this.partitions.set(pkey(p.topic, p.partition), structuredClone(p));
    for (const g of data.offsets) {
      this.offsets.set(g.groupId, new Map(g.offsets.map((o) => [pkey(o.topic, o.partition), { ...o }])));
    }
    for (const g of data.generations) this.generations.set(g.groupId, g.generation);
  }
}
