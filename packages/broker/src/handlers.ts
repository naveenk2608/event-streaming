import {
  ApiKey,
  CONSUMER_REPLICA_ID,
  createTopicsRequestSchema,
  decodeFetchRequest,
  decodeJson,
  describeGroupsRequestSchema,
  type DescribeGroupsResponse,
  decodeProduceRequest,
  deleteTopicsRequestSchema,
  encodeFetchResponse,
  encodeJson,
  encodeProduceResponse,
  ErrorCode,
  isApiKey,
  alterPartitionRequestSchema,
  findCoordinatorRequestSchema,
  heartbeatRequestSchema,
  initProducerIdRequestSchema,
  joinGroupRequestSchema,
  leaveGroupRequestSchema,
  offsetCommitRequestSchema,
  offsetFetchRequestSchema,
  leaderAndIsrRequestSchema,
  offsetsForLeaderEpochRequestSchema,
  listOffsetsRequestSchema,
  ListOffsetsTimestamp,
  MalformedFrameError,
  metadataRequestSchema,
  updateMetadataRequestSchema,
  brokerHeartbeatRequestSchema,
  raftAppendRequestSchema,
  raftInstallSnapshotRequestSchema,
  raftVoteRequestSchema,
  type BrokerHeartbeatResponse,
  type RaftAppendResponse,
  type RaftInstallSnapshotResponse,
  type RaftVoteResponse,
  type AlterPartitionResponse,
  type FindCoordinatorResponse,
  type HeartbeatResponse,
  type InitProducerIdResponse,
  type JoinGroupResponse,
  type LeaveGroupResponse,
  type OffsetCommitResponse,
  type OffsetFetchResponse,
  type CreateTopicsResponse,
  type OffsetsForLeaderEpochResponse,
  type LeaderAndIsrResponse,
  type UpdateMetadataResponse,
  type DecodedRequest,
  type FrameBody,
  type ListOffsetsResponse,
  type MetadataResponse,
} from '@tributary/protocol';
import type { Logger } from '@tributary/common';
import type { MetadataCache } from './metadata/metadata-cache.js';
import type { ReplicaManager } from './replica-manager.js';
import type { RequestHandler } from './connection.js';
import type { BrokerMetrics } from './metrics.js';

/** What the request handlers need from the broker. */
export interface BrokerRuntime {
  brokerId: number;
  logger: Logger;
  metadata: MetadataCache;
  replicas: ReplicaManager;
  metrics: BrokerMetrics;
  createTopics(request: ReturnType<typeof createTopicsRequestSchema.parse>): Promise<CreateTopicsResponse>;
  deleteTopics(request: ReturnType<typeof deleteTopicsRequestSchema.parse>): Promise<CreateTopicsResponse>;
  leaderAndIsr(request: ReturnType<typeof leaderAndIsrRequestSchema.parse>): Promise<LeaderAndIsrResponse>;
  alterPartition(
    request: ReturnType<typeof alterPartitionRequestSchema.parse>,
  ): Promise<AlterPartitionResponse>;
  offsetsForLeaderEpoch(
    request: ReturnType<typeof offsetsForLeaderEpochRequestSchema.parse>,
  ): OffsetsForLeaderEpochResponse;
  initProducerId(
    request: ReturnType<typeof initProducerIdRequestSchema.parse>,
  ): Promise<InitProducerIdResponse>;
  findCoordinator(request: ReturnType<typeof findCoordinatorRequestSchema.parse>): FindCoordinatorResponse;
  joinGroup(request: ReturnType<typeof joinGroupRequestSchema.parse>): Promise<JoinGroupResponse>;
  heartbeat(request: ReturnType<typeof heartbeatRequestSchema.parse>): HeartbeatResponse;
  leaveGroup(request: ReturnType<typeof leaveGroupRequestSchema.parse>): LeaveGroupResponse;
  offsetCommit(request: ReturnType<typeof offsetCommitRequestSchema.parse>): Promise<OffsetCommitResponse>;
  offsetFetch(request: ReturnType<typeof offsetFetchRequestSchema.parse>): Promise<OffsetFetchResponse>;
  describeGroups(
    request: ReturnType<typeof describeGroupsRequestSchema.parse>,
  ): Promise<DescribeGroupsResponse>;
  updateMetadata(
    request: ReturnType<typeof updateMetadataRequestSchema.parse>,
  ): Promise<UpdateMetadataResponse>;
  raftVote(request: ReturnType<typeof raftVoteRequestSchema.parse>): Promise<RaftVoteResponse>;
  raftAppend(request: ReturnType<typeof raftAppendRequestSchema.parse>): Promise<RaftAppendResponse>;
  raftInstallSnapshot(
    request: ReturnType<typeof raftInstallSnapshotRequestSchema.parse>,
  ): Promise<RaftInstallSnapshotResponse>;
  brokerHeartbeat(request: ReturnType<typeof brokerHeartbeatRequestSchema.parse>): BrokerHeartbeatResponse;
}

/** The smallest valid response body for each API, carrying only a top-level error. */
export function errorResponseBody(apiKey: number, errorCode: ErrorCode): FrameBody {
  switch (apiKey) {
    case ApiKey.Produce:
      return encodeProduceResponse({ errorCode, topics: [] });
    case ApiKey.Fetch:
      return encodeFetchResponse({ errorCode, topics: [] });
    case ApiKey.Metadata:
      return encodeJson({ errorCode, controllerId: -1, controllerEpoch: -1, brokers: [], topics: [] });
    case ApiKey.LeaderAndIsr:
      return encodeJson({ errorCode, partitions: [] });
    case ApiKey.UpdateMetadata:
      return encodeJson({ errorCode });
    case ApiKey.InitProducerId:
      return encodeJson({ errorCode, producerId: -1, producerEpoch: -1 });
    case ApiKey.FindCoordinator:
      return encodeJson({ errorCode, coordinator: null });
    case ApiKey.JoinGroup:
      return encodeJson({ errorCode, generation: -1, memberId: '', members: [], assignment: [] });
    case ApiKey.Heartbeat:
    case ApiKey.LeaveGroup:
      return encodeJson({ errorCode });
    case ApiKey.OffsetCommit:
      return encodeJson({ errorCode, results: [] });
    case ApiKey.OffsetFetch:
      return encodeJson({ errorCode, offsets: [] });
    case ApiKey.DescribeGroups:
      return encodeJson({ errorCode, groups: [] });
    case ApiKey.AlterPartition:
      return encodeJson({
        errorCode,
        errorMessage: null,
        leader: -1,
        leaderEpoch: -1,
        isr: [],
        partitionEpoch: -1,
      });
    default:
      return encodeJson({ errorCode, topics: [] });
  }
}

function metadataResponse(rt: BrokerRuntime, topics: string[] | null): MetadataResponse {
  const names = topics ?? rt.metadata.topics().map((t) => t.name);
  return {
    errorCode: ErrorCode.NONE,
    controllerId: rt.metadata.controllerId,
    controllerEpoch: rt.metadata.controllerEpoch,
    brokers: rt.metadata.brokers(),
    offlineBrokers: rt.metadata.offlineBrokers(),
    topics: names.map((name) => {
      const topic = rt.metadata.topic(name);
      return topic
        ? {
            name,
            errorCode: ErrorCode.NONE,
            partitions: topic.partitions,
            config: topic.config as Record<string, string | number | boolean>,
          }
        : { name, errorCode: ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, partitions: [], config: {} };
    }),
  };
}

function listOffsets(rt: BrokerRuntime, body: Buffer): ListOffsetsResponse {
  const req = decodeJson(listOffsetsRequestSchema, body, 'ListOffsets request');
  return {
    errorCode: ErrorCode.NONE,
    topics: req.topics.map((t) => ({
      topic: t.topic,
      partitions: t.partitions.map((p) => {
        const partition = rt.replicas.get(t.topic, p.partition);
        if (!partition || !partition.isLeader) {
          const errorCode = rt.metadata.partition(t.topic, p.partition)
            ? ErrorCode.NOT_LEADER_OR_FOLLOWER
            : ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
          return { partition: p.partition, errorCode, offset: -1, leaderEpoch: -1 };
        }
        if (p.currentLeaderEpoch >= 0 && p.currentLeaderEpoch < partition.leaderEpoch) {
          return {
            partition: p.partition,
            errorCode: ErrorCode.FENCED_LEADER_EPOCH,
            offset: -1,
            leaderEpoch: -1,
          };
        }
        const offset =
          p.timestamp === ListOffsetsTimestamp.Earliest ? partition.logStartOffset : partition.highWatermark;
        return {
          partition: p.partition,
          errorCode: ErrorCode.NONE,
          offset,
          leaderEpoch: partition.leaderEpoch,
        };
      }),
    })),
  };
}

/** Routes each request to its handler. Unknown APIs close the connection. */
export function createRequestHandler(rt: BrokerRuntime): RequestHandler {
  return async (request: DecodedRequest): Promise<FrameBody | null> => {
    if (!isApiKey(request.apiKey) || request.apiVersion !== 0) {
      throw new Error(`Unsupported API ${request.apiKey} version ${request.apiVersion}`);
    }
    try {
      switch (request.apiKey) {
        case ApiKey.Produce: {
          const req = decodeProduceRequest(request.body);
          rt.metrics.recordProduceRequest(req.acks);
          for (const t of req.topics) {
            rt.metrics.recordTopicBytesIn(
              t.topic,
              t.partitions.reduce((n, p) => n + p.records.length, 0),
            );
          }
          const pending = rt.replicas.produce(req);
          if (req.acks === 0) {
            pending.catch((err: unknown) => rt.logger.error({ err }, 'acks=0 produce failed'));
            return null;
          }
          return encodeProduceResponse(await pending);
        }
        case ApiKey.Fetch: {
          const req = decodeFetchRequest(request.body);
          const kind = req.replicaId === CONSUMER_REPLICA_ID ? 'consumer' : 'replica';
          rt.metrics.recordFetchRequest(kind);
          const res = await rt.replicas.fetch(req);
          for (const t of res.topics) {
            rt.metrics.recordTopicBytesOut(
              t.topic,
              kind,
              t.partitions.reduce((n, p) => n + p.records.length, 0),
            );
          }
          return encodeFetchResponse(res);
        }
        case ApiKey.ListOffsets:
          return encodeJson(listOffsets(rt, request.body));
        case ApiKey.Metadata: {
          const req = decodeJson(metadataRequestSchema, request.body, 'Metadata request');
          return encodeJson(metadataResponse(rt, req.topics));
        }
        case ApiKey.CreateTopics: {
          const req = decodeJson(createTopicsRequestSchema, request.body, 'CreateTopics request');
          return encodeJson(await rt.createTopics(req));
        }
        case ApiKey.DeleteTopics: {
          const req = decodeJson(deleteTopicsRequestSchema, request.body, 'DeleteTopics request');
          return encodeJson(await rt.deleteTopics(req));
        }
        case ApiKey.LeaderAndIsr: {
          const req = decodeJson(leaderAndIsrRequestSchema, request.body, 'LeaderAndIsr request');
          return encodeJson(await rt.leaderAndIsr(req));
        }
        case ApiKey.InitProducerId:
          return encodeJson(
            await rt.initProducerId(
              decodeJson(initProducerIdRequestSchema, request.body, 'InitProducerId request'),
            ),
          );
        case ApiKey.FindCoordinator:
          return encodeJson(
            rt.findCoordinator(
              decodeJson(findCoordinatorRequestSchema, request.body, 'FindCoordinator request'),
            ),
          );
        case ApiKey.JoinGroup:
          return encodeJson(
            await rt.joinGroup(decodeJson(joinGroupRequestSchema, request.body, 'JoinGroup request')),
          );
        case ApiKey.Heartbeat:
          return encodeJson(
            rt.heartbeat(decodeJson(heartbeatRequestSchema, request.body, 'Heartbeat request')),
          );
        case ApiKey.LeaveGroup:
          return encodeJson(
            rt.leaveGroup(decodeJson(leaveGroupRequestSchema, request.body, 'LeaveGroup request')),
          );
        case ApiKey.OffsetCommit:
          return encodeJson(
            await rt.offsetCommit(
              decodeJson(offsetCommitRequestSchema, request.body, 'OffsetCommit request'),
            ),
          );
        case ApiKey.OffsetFetch:
          return encodeJson(
            await rt.offsetFetch(decodeJson(offsetFetchRequestSchema, request.body, 'OffsetFetch request')),
          );
        case ApiKey.DescribeGroups:
          return encodeJson(
            await rt.describeGroups(
              decodeJson(describeGroupsRequestSchema, request.body, 'DescribeGroups request'),
            ),
          );
        case ApiKey.AlterPartition: {
          const req = decodeJson(alterPartitionRequestSchema, request.body, 'AlterPartition request');
          return encodeJson(await rt.alterPartition(req));
        }
        case ApiKey.OffsetsForLeaderEpoch: {
          const req = decodeJson(
            offsetsForLeaderEpochRequestSchema,
            request.body,
            'OffsetsForLeaderEpoch request',
          );
          return encodeJson(rt.offsetsForLeaderEpoch(req));
        }
        case ApiKey.UpdateMetadata: {
          const req = decodeJson(updateMetadataRequestSchema, request.body, 'UpdateMetadata request');
          return encodeJson(await rt.updateMetadata(req));
        }
        case ApiKey.RaftVote:
          return encodeJson(
            await rt.raftVote(decodeJson(raftVoteRequestSchema, request.body, 'RaftVote request')),
          );
        case ApiKey.RaftAppend:
          return encodeJson(
            await rt.raftAppend(decodeJson(raftAppendRequestSchema, request.body, 'RaftAppend request')),
          );
        case ApiKey.RaftInstallSnapshot:
          return encodeJson(
            await rt.raftInstallSnapshot(
              decodeJson(raftInstallSnapshotRequestSchema, request.body, 'RaftInstallSnapshot request'),
            ),
          );
        case ApiKey.BrokerHeartbeat:
          return encodeJson(
            rt.brokerHeartbeat(
              decodeJson(brokerHeartbeatRequestSchema, request.body, 'BrokerHeartbeat request'),
            ),
          );
        default:
          return errorResponseBody(request.apiKey, ErrorCode.INVALID_REQUEST);
      }
    } catch (err) {
      if (err instanceof MalformedFrameError) {
        rt.logger.warn({ err, apiKey: request.apiKey }, 'invalid request body');
        return errorResponseBody(request.apiKey, ErrorCode.INVALID_REQUEST);
      }
      throw err;
    }
  };
}
