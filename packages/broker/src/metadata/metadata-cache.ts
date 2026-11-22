import type { BrokerInfo, PartitionMetadata } from '@tributary/protocol';
import type { TopicConfig } from '@tributary/controller';

export interface CachedTopic {
  name: string;
  topicId: string;
  replicationFactor: number;
  config: TopicConfig;
  partitions: PartitionMetadata[];
}

export interface MetadataSnapshot {
  controllerId: number;
  controllerEpoch: number;
  brokers: BrokerInfo[];
  topics: CachedTopic[];
}

/**
 * Every broker keeps the full cluster metadata in memory so it can answer any Metadata request. In Phase 2
 * the broker fills it from local metadata; from Phase 3 the controller's UpdateMetadata requests do.
 */
export class MetadataCache {
  private snapshot: MetadataSnapshot = { controllerId: -1, controllerEpoch: -1, brokers: [], topics: [] };
  private topicIndex = new Map<string, CachedTopic>();

  update(snapshot: MetadataSnapshot): void {
    this.snapshot = snapshot;
    this.topicIndex = new Map(snapshot.topics.map((t) => [t.name, t]));
  }

  get controllerId(): number {
    return this.snapshot.controllerId;
  }

  get controllerEpoch(): number {
    return this.snapshot.controllerEpoch;
  }

  brokers(): BrokerInfo[] {
    return this.snapshot.brokers;
  }

  topics(): CachedTopic[] {
    return this.snapshot.topics;
  }

  topic(name: string): CachedTopic | undefined {
    return this.topicIndex.get(name);
  }

  partition(topic: string, partition: number): PartitionMetadata | undefined {
    return this.topicIndex.get(topic)?.partitions.find((p) => p.partition === partition);
  }
}
