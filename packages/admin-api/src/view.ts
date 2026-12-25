import type { AdminClient, ClusterClient, ConsumerRecord, GroupLag } from '@tributary/client';
import { Consumer } from '@tributary/client';
import type { MetadataStore } from '@tributary/controller';
import type { DescribedGroup, TopicMetadata } from '@tributary/protocol';

/**
 * What the admin API can read from PostgreSQL in lease mode: topic config and every registered broker.
 * Optional: the brokers' Metadata answers carry topic config and the registered brokers that are down too,
 * which is all a Raft-mode cluster offers.
 */
export type TopicConfigSource = Pick<MetadataStore, 'loadState' | 'listBrokers'>;

export interface BrokerView {
  brokerId: number;
  host: string;
  port: number;
  controller: boolean;
  /** False for a registered broker that is missing from the controller's live set. */
  live: boolean;
}

export interface BrokersView {
  controllerId: number;
  controllerEpoch: number;
  brokers: BrokerView[];
}

export interface TopicView {
  name: string;
  partitions: number;
  replicationFactor: number;
  config: Record<string, unknown>;
  underReplicated: number;
  offline: number;
  /** Where each partition's replicas live, for the dashboard's replica map. */
  placement: PlacementView[];
}

export interface PlacementView {
  partition: number;
  leader: number;
  replicas: number[];
  isr: number[];
}

export interface PartitionView {
  partition: number;
  leader: number;
  leaderEpoch: number;
  replicas: number[];
  isr: number[];
  /** null while the partition is offline, because only its leader can answer ListOffsets. */
  logStartOffset: number | null;
  highWatermark: number | null;
}

export interface MessageView {
  partition: number;
  offset: number;
  timestamp: number;
  key: DecodedBytes | null;
  value: DecodedBytes | null;
  headers: { key: string; value: DecodedBytes | null }[];
}

/** Bytes shown as JSON or UTF-8 when they decode cleanly, and as base64 otherwise. */
export type DecodedBytes =
  | { encoding: 'json'; data: unknown }
  | { encoding: 'utf8'; data: string }
  | { encoding: 'base64'; data: string };

export interface ClusterSummary extends BrokersView {
  topics: number;
  partitions: number;
  underReplicated: number;
  offline: number;
}

export const isUnderReplicated = (p: { leader: number; isr: number[]; replicas: number[] }): boolean =>
  p.leader >= 0 && p.isr.length < p.replicas.length;
export const isOffline = (p: { leader: number }): boolean => p.leader < 0;

const utf8 = new TextDecoder('utf-8', { fatal: true });

export function decodeBytes(bytes: Buffer | null): DecodedBytes | null {
  if (bytes === null) return null;
  let text: string;
  try {
    text = utf8.decode(bytes);
  } catch {
    return { encoding: 'base64', data: bytes.toString('base64') };
  }
  // Control characters other than whitespace mean binary data that happens to be valid UTF-8.
  // eslint-disable-next-line no-control-regex
  if (/[\u0000-\u0008\u000e-\u001f]/.test(text))
    return { encoding: 'base64', data: bytes.toString('base64') };
  const trimmed = text.trim();
  if (trimmed.startsWith('{') || trimmed.startsWith('[') || trimmed.startsWith('"')) {
    try {
      return { encoding: 'json', data: JSON.parse(text) as unknown };
    } catch {
      // not JSON after all
    }
  }
  return { encoding: 'utf8', data: text };
}

type TopicConfigs = Map<string, { replicationFactor: number; config: Record<string, unknown> }>;

function summarise(brokers: BrokersView, topics: TopicMetadata[]): ClusterSummary {
  const partitions = topics.flatMap((t) => t.partitions);
  return {
    ...brokers,
    topics: topics.length,
    partitions: partitions.length,
    underReplicated: partitions.filter(isUnderReplicated).length,
    offline: partitions.filter(isOffline).length,
  };
}

function topicViews(topics: TopicMetadata[], configs: TopicConfigs): TopicView[] {
  return [...topics]
    .sort((a, b) => a.name.localeCompare(b.name))
    .map((t) => {
      const stored = configs.get(t.name);
      return {
        name: t.name,
        partitions: t.partitions.length,
        replicationFactor: stored?.replicationFactor ?? t.partitions[0]?.replicas.length ?? 0,
        config: stored?.config ?? t.config ?? {},
        underReplicated: t.partitions.filter(isUnderReplicated).length,
        offline: t.partitions.filter(isOffline).length,
        placement: [...t.partitions]
          .sort((a, b) => a.partition - b.partition)
          .map(({ partition, leader, replicas, isr }) => ({ partition, leader, replicas, isr })),
      };
    });
}

/** Read model over the cluster: brokers and topics from Metadata, offsets from ListOffsets. */
export class ClusterView {
  constructor(
    private readonly admin: AdminClient,
    private readonly configSource?: TopicConfigSource,
  ) {}

  async brokers(): Promise<BrokersView> {
    const [cluster, registered] = await Promise.all([
      this.admin.describeCluster(),
      this.configSource?.listBrokers().catch(() => []) ?? [],
    ]);
    const live = new Set(cluster.brokers.map((b) => b.brokerId));
    const down = new Map<number, { brokerId: number; host: string; port: number }>();
    for (const b of [...(cluster.offlineBrokers ?? []), ...registered]) {
      if (!live.has(b.brokerId)) down.set(b.brokerId, b);
    }
    return {
      controllerId: cluster.controllerId,
      controllerEpoch: cluster.controllerEpoch,
      brokers: [
        ...cluster.brokers.map((b) => ({
          ...b,
          controller: b.brokerId === cluster.controllerId,
          live: true,
        })),
        ...[...down.values()].map((b) => ({ ...b, controller: false, live: false })),
      ].sort((a, b) => a.brokerId - b.brokerId),
    };
  }

  async summary(): Promise<ClusterSummary> {
    const [brokers, topics] = await Promise.all([this.brokers(), this.admin.describeTopics()]);
    return summarise(brokers, topics);
  }

  async topics(): Promise<TopicView[]> {
    const [topics, configs] = await Promise.all([this.admin.describeTopics(), this.topicConfigs()]);
    return topicViews(topics, configs);
  }

  /** Everything the dashboard's event stream sends, from one read of the cluster metadata. */
  async snapshot(): Promise<{ cluster: ClusterSummary; topics: TopicView[]; groups: DescribedGroup[] }> {
    const [brokers, topics, configs, groups] = await Promise.all([
      this.brokers(),
      this.admin.describeTopics(),
      this.topicConfigs(),
      this.groups(),
    ]);
    return { cluster: summarise(brokers, topics), topics: topicViews(topics, configs), groups };
  }

  /** The topic's metadata, or undefined when the cluster does not know it. */
  async topic(name: string): Promise<TopicMetadata | undefined> {
    const [topic] = await this.admin.describeTopics([name]);
    return topic && topic.partitions.length > 0 ? topic : undefined;
  }

  async partitions(name: string): Promise<PartitionView[] | undefined> {
    const topic = await this.topic(name);
    if (!topic) return undefined;
    return Promise.all(
      [...topic.partitions]
        .sort((a, b) => a.partition - b.partition)
        .map(async (p) => {
          const [logStartOffset, highWatermark] = isOffline(p)
            ? [null, null]
            : await Promise.all([
                this.admin.listOffset(name, p.partition, 'earliest').catch(() => null),
                this.admin.listOffset(name, p.partition, 'latest').catch(() => null),
              ]);
          return {
            partition: p.partition,
            leader: p.leader,
            leaderEpoch: p.leaderEpoch,
            replicas: p.replicas,
            isr: p.isr,
            logStartOffset,
            highWatermark,
          };
        }),
    );
  }

  /** Up to `limit` records of one partition from `offset`, read straight from its leader. */
  async messages(topic: string, partition: number, offset: number, limit: number): Promise<MessageView[]> {
    const end = await this.admin.listOffset(topic, partition, 'latest');
    const start = Math.max(offset, await this.admin.listOffset(topic, partition, 'earliest'));
    if (start >= end) return [];
    const consumer = new Consumer(this.admin.cluster as ClusterClient, { fetchMaxWaitMs: 50 });
    const out: ConsumerRecord[] = [];
    try {
      consumer.assign([{ topic, partition }]);
      consumer.seek(topic, partition, start);
      const deadline = Date.now() + 5_000;
      while (out.length < limit && (consumer.position(topic, partition) ?? start) < end) {
        if (Date.now() > deadline) break;
        out.push(...(await consumer.poll(50)));
      }
    } finally {
      await consumer.close();
    }
    return out.slice(0, limit).map((r) => ({
      partition: r.partition,
      offset: r.offset,
      timestamp: r.timestamp,
      key: decodeBytes(r.key),
      value: decodeBytes(r.value),
      headers: r.headers.map((h) => ({ key: h.key, value: decodeBytes(h.value) })),
    }));
  }

  groups(): Promise<DescribedGroup[]> {
    return this.admin.describeGroups();
  }

  groupLag(groupId: string): Promise<GroupLag[]> {
    return this.admin.groupLag(groupId);
  }

  private async topicConfigs(): Promise<TopicConfigs> {
    if (!this.configSource) return new Map();
    const state = await this.configSource.loadState();
    return new Map(
      state.topics.map((t) => [
        t.name,
        { replicationFactor: t.replicationFactor, config: t.config as Record<string, unknown> },
      ]),
    );
  }
}
