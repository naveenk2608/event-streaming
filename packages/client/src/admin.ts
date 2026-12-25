import { delay } from '@tributary/common';
import {
  ApiKey,
  createTopicsResponseSchema,
  decodeJson,
  deleteTopicsResponseSchema,
  describeGroupsResponseSchema,
  type DescribedGroup,
  encodeJson,
  ErrorCode,
  listOffsetsResponseSchema,
  offsetFetchResponseSchema,
  ListOffsetsTimestamp,
  ProtocolError,
  type BrokerInfo,
  type TopicMetadata,
  type TopicResult,
} from '@tributary/protocol';
import { ClusterClient, type ClusterClientOptions } from './cluster.js';
import { findCoordinator } from './group.js';

export interface NewTopic {
  name: string;
  partitions: number;
  replicationFactor?: number;
  config?: Record<string, string | number | boolean>;
}

export interface GroupLag {
  topic: string;
  partition: number;
  committed: number;
  highWatermark: number;
  lag: number;
}

export interface ClusterDescription {
  controllerId: number;
  controllerEpoch: number;
  /** Live brokers. */
  brokers: BrokerInfo[];
  /** Registered brokers that are not alive right now. */
  offlineBrokers: BrokerInfo[];
}

/** Topic administration and cluster inspection. */
export class AdminClient {
  readonly cluster: ClusterClient;
  private readonly ownsCluster: boolean;

  constructor(options: ClusterClientOptions | ClusterClient) {
    this.ownsCluster = !(options instanceof ClusterClient);
    this.cluster = options instanceof ClusterClient ? options : new ClusterClient(options);
  }

  private async toController<T>(
    apiKey: number,
    body: unknown,
    parse: (b: Buffer) => T,
    retries = 6,
  ): Promise<T> {
    let lastError: unknown;
    for (let attempt = 0; attempt <= retries; attempt++) {
      // Brokers learn about a new controller a moment after it is elected, so back off between tries
      // rather than spending every retry in the same instant (about 3.5 s in all by default).
      if (attempt > 0) await delay(Math.min(1_000, 100 * 2 ** (attempt - 1)));
      try {
        const res = parse(await this.cluster.sendToController(apiKey, encodeJson(body)));
        const top = (res as { errorCode: number }).errorCode;
        if (top === ErrorCode.NOT_CONTROLLER) {
          await this.cluster.refreshMetadata();
          lastError = new ProtocolError(ErrorCode.NOT_CONTROLLER);
          continue;
        }
        if (top !== ErrorCode.NONE) throw new ProtocolError(top as ErrorCode);
        return res;
      } catch (err) {
        lastError = err;
        if (err instanceof ProtocolError && !err.retriable) throw err;
        await this.cluster.refreshMetadata().catch(() => undefined);
      }
    }
    throw lastError;
  }

  /** Creates topics; resolves with each topic's result, throwing only when the request itself fails. */
  async createTopics(topics: NewTopic[], timeoutMs = 30_000): Promise<TopicResult[]> {
    const res = await this.toController(
      ApiKey.CreateTopics,
      { topics: topics.map((t) => ({ ...t, config: t.config ?? {} })), timeoutMs },
      (b) => decodeJson(createTopicsResponseSchema, b, 'CreateTopics response'),
    );
    await this.cluster.refreshMetadata();
    return res.topics;
  }

  /** Creates one topic and throws if it fails. */
  async createTopic(topic: NewTopic): Promise<void> {
    const [result] = await this.createTopics([topic]);
    if (!result || result.errorCode !== ErrorCode.NONE) {
      throw new ProtocolError(
        (result?.errorCode ?? ErrorCode.INVALID_REQUEST) as ErrorCode,
        result?.errorMessage ?? topic.name,
      );
    }
  }

  async deleteTopics(names: string[], timeoutMs = 30_000): Promise<TopicResult[]> {
    const res = await this.toController(ApiKey.DeleteTopics, { topics: names, timeoutMs }, (b) =>
      decodeJson(deleteTopicsResponseSchema, b, 'DeleteTopics response'),
    );
    await this.cluster.refreshMetadata();
    return res.topics;
  }

  /** Topic metadata (partitions with leader, replicas and ISR); every topic when `names` is omitted. */
  async describeTopics(names?: string[]): Promise<TopicMetadata[]> {
    const meta = await this.cluster.refreshMetadata();
    if (!names) return meta.topics;
    return names.map(
      (name) =>
        meta.topics.find((t) => t.name === name) ?? {
          name,
          errorCode: ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
          partitions: [],
          config: {},
        },
    );
  }

  async describeCluster(): Promise<ClusterDescription> {
    const meta = await this.cluster.refreshMetadata();
    return {
      controllerId: meta.controllerId,
      controllerEpoch: meta.controllerEpoch,
      brokers: meta.brokers,
      offlineBrokers: meta.offlineBrokers,
    };
  }

  /** The earliest offset, or the latest (the high watermark), of one partition. */
  async listOffset(topic: string, partition: number, which: 'earliest' | 'latest'): Promise<number> {
    for (let attempt = 0; ; attempt++) {
      const p = await this.cluster.partition(topic, partition);
      const body = await this.cluster.send(
        p.leader,
        ApiKey.ListOffsets,
        encodeJson({
          replicaId: -1,
          topics: [
            {
              topic,
              partitions: [
                {
                  partition,
                  timestamp:
                    which === 'earliest' ? ListOffsetsTimestamp.Earliest : ListOffsetsTimestamp.Latest,
                  currentLeaderEpoch: -1,
                },
              ],
            },
          ],
        }),
      );
      const res = decodeJson(listOffsetsResponseSchema, body, 'ListOffsets response');
      const result = res.topics[0]?.partitions[0];
      const code = (result?.errorCode ?? res.errorCode) as ErrorCode;
      if (code === ErrorCode.NONE && result) return result.offset;
      const err = new ProtocolError(code, `ListOffsets ${topic}-${partition}`);
      if (!err.retriable || attempt >= 5) throw err;
      await this.cluster.refreshMetadata();
    }
  }

  /** Groups with their state, generation and members; every known group when `groupIds` is omitted. */
  async describeGroups(groupIds?: string[]): Promise<DescribedGroup[]> {
    const res = await this.toController(ApiKey.DescribeGroups, { groupIds: groupIds ?? null }, (b) =>
      decodeJson(describeGroupsResponseSchema, b, 'DescribeGroups response'),
    );
    return res.groups;
  }

  /** Committed offsets of a group, from its coordinator. */
  async committedOffsets(groupId: string): Promise<{ topic: string; partition: number; offset: number }[]> {
    const coordinator = await findCoordinator(this.cluster, groupId);
    const conn = await this.cluster.connectionToAddress(coordinator.host, coordinator.port);
    const res = decodeJson(
      offsetFetchResponseSchema,
      await conn.request(ApiKey.OffsetFetch, encodeJson({ groupId, partitions: null }), {
        timeoutMs: 10_000,
      }),
      'OffsetFetch response',
    );
    if (res.errorCode !== ErrorCode.NONE)
      throw new ProtocolError(res.errorCode as ErrorCode, `OffsetFetch ${groupId}`);
    return res.offsets.map((o) => ({ topic: o.topic, partition: o.partition, offset: o.offset }));
  }

  /** Lag per committed partition: the partition's high watermark minus the group's committed offset. */
  async groupLag(groupId: string): Promise<GroupLag[]> {
    const committed = await this.committedOffsets(groupId);
    const out: GroupLag[] = [];
    for (const c of committed) {
      const highWatermark = await this.listOffset(c.topic, c.partition, 'latest');
      out.push({ ...c, committed: c.offset, highWatermark, lag: Math.max(0, highWatermark - c.offset) });
    }
    return out;
  }

  async close(): Promise<void> {
    if (this.ownsCluster) await this.cluster.close();
  }
}
