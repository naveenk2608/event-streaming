import { z } from 'zod';
import { MalformedFrameError } from '../frame.js';

/** Control-plane bodies are UTF-8 JSON validated with zod, which keeps them easy to debug. */
export function encodeJson(value: unknown): Buffer {
  return Buffer.from(JSON.stringify(value), 'utf8');
}

export function decodeJson<S extends z.ZodType>(schema: S, body: Buffer, what: string): z.output<S> {
  let raw: unknown;
  try {
    raw = JSON.parse(body.toString('utf8'));
  } catch (err) {
    throw new MalformedFrameError(`Malformed ${what}: ${(err as Error).message}`);
  }
  const result = schema.safeParse(raw);
  if (!result.success) {
    const issues = result.error.issues.map((i) => `${i.path.join('.') || '(root)'}: ${i.message}`).join('; ');
    throw new MalformedFrameError(`Invalid ${what}: ${issues}`);
  }
  return result.data;
}

const errorCode = z.number().int().min(0);
const int = z.number().int();
const topicName = z.string().regex(/^[a-zA-Z0-9._-]{1,200}$/, 'topic names use letters, digits, . _ -');

// Metadata (3) ---------------------------------------------------------------------------------------

export const metadataRequestSchema = z.object({
  /** null means every topic. */
  topics: z.array(z.string()).nullable(),
});
export type MetadataRequest = z.output<typeof metadataRequestSchema>;

export const brokerInfoSchema = z.object({ brokerId: int, host: z.string(), port: int });
export type BrokerInfo = z.output<typeof brokerInfoSchema>;

export const partitionMetadataSchema = z.object({
  partition: int,
  errorCode,
  /** −1 while the partition is offline. */
  leader: int,
  leaderEpoch: int,
  replicas: z.array(int),
  isr: z.array(int),
});
export type PartitionMetadata = z.output<typeof partitionMetadataSchema>;

export const topicMetadataSchema = z.object({
  name: z.string(),
  errorCode,
  partitions: z.array(partitionMetadataSchema),
  /** The topic's own settings (retention, cleanup policy and so on); empty for an unknown topic. */
  config: z.record(z.string(), z.union([z.string(), z.number(), z.boolean()])).default({}),
});
export type TopicMetadata = z.output<typeof topicMetadataSchema>;

export const metadataResponseSchema = z.object({
  errorCode,
  /** −1 when no controller is known. */
  controllerId: int,
  controllerEpoch: int,
  brokers: z.array(brokerInfoSchema),
  topics: z.array(topicMetadataSchema),
  /** Registered brokers that are not alive right now, so tools can show them as down. */
  offlineBrokers: z.array(brokerInfoSchema).default([]),
});
export type MetadataResponse = z.output<typeof metadataResponseSchema>;

// CreateTopics (4) -----------------------------------------------------------------------------------

export const topicConfigValueSchema = z.union([z.string(), z.number(), z.boolean()]);

export const createTopicsRequestSchema = z.object({
  topics: z.array(
    z.object({
      name: topicName,
      partitions: int.min(1).max(10_000),
      /** Omitted: the broker's default.replication.factor. */
      replicationFactor: int.min(1).max(100).optional(),
      config: z.record(z.string(), topicConfigValueSchema).default({}),
    }),
  ),
  timeoutMs: int.min(0).default(30_000),
});
export type CreateTopicsRequest = z.input<typeof createTopicsRequestSchema>;

export const topicResultSchema = z.object({
  name: z.string(),
  errorCode,
  errorMessage: z.string().nullable(),
});
export type TopicResult = z.output<typeof topicResultSchema>;

export const createTopicsResponseSchema = z.object({ errorCode, topics: z.array(topicResultSchema) });
export type CreateTopicsResponse = z.output<typeof createTopicsResponseSchema>;

// DeleteTopics (5) -----------------------------------------------------------------------------------

export const deleteTopicsRequestSchema = z.object({
  topics: z.array(z.string()),
  timeoutMs: int.min(0).default(30_000),
});
export type DeleteTopicsRequest = z.input<typeof deleteTopicsRequestSchema>;

export const deleteTopicsResponseSchema = createTopicsResponseSchema;
export type DeleteTopicsResponse = CreateTopicsResponse;

// ListOffsets (2) ------------------------------------------------------------------------------------

/** Special timestamps: the earliest offset, or the latest (the high watermark). */
export const ListOffsetsTimestamp = { Earliest: -2, Latest: -1 } as const;

export const listOffsetsRequestSchema = z.object({
  replicaId: int.default(-1),
  topics: z.array(
    z.object({
      topic: z.string(),
      partitions: z.array(
        z.object({
          partition: int,
          timestamp: z.union([z.literal(-2), z.literal(-1)]),
          currentLeaderEpoch: int.default(-1),
        }),
      ),
    }),
  ),
});
export type ListOffsetsRequest = z.input<typeof listOffsetsRequestSchema>;

export const listOffsetsResponseSchema = z.object({
  errorCode,
  topics: z.array(
    z.object({
      topic: z.string(),
      partitions: z.array(z.object({ partition: int, errorCode, offset: int, leaderEpoch: int })),
    }),
  ),
});
export type ListOffsetsResponse = z.output<typeof listOffsetsResponseSchema>;

// Controller -> broker requests. Every one carries the controller epoch, and brokers reject an epoch older
// than the newest they have seen with STALE_CONTROLLER_EPOCH.

const topicConfigRecord = z.record(z.string(), topicConfigValueSchema);

// LeaderAndIsr (12) ----------------------------------------------------------------------------------

export const leaderAndIsrPartitionSchema = z.object({
  topic: z.string(),
  partition: int,
  topicId: z.string(),
  /** −1 while offline. */
  leader: int,
  leaderEpoch: int,
  isr: z.array(int),
  replicas: z.array(int),
  partitionEpoch: int,
  /** The topic's settings, so the broker can open the log with them. */
  config: topicConfigRecord.default({}),
});
export type LeaderAndIsrPartition = z.output<typeof leaderAndIsrPartitionSchema>;

export const leaderAndIsrRequestSchema = z.object({
  controllerId: int,
  controllerEpoch: int,
  partitions: z.array(leaderAndIsrPartitionSchema),
  /** Replicas to stop and delete (their topic was deleted or they moved away). */
  deletePartitions: z.array(z.object({ topic: z.string(), partition: int })).default([]),
  /** Addresses of the leaders named above, so followers can start fetching at once. */
  liveLeaders: z.array(brokerInfoSchema).default([]),
});
export type LeaderAndIsrRequest = z.input<typeof leaderAndIsrRequestSchema>;

export const leaderAndIsrResponseSchema = z.object({
  errorCode,
  partitions: z.array(z.object({ topic: z.string(), partition: int, errorCode })),
});
export type LeaderAndIsrResponse = z.output<typeof leaderAndIsrResponseSchema>;

// UpdateMetadata (13) --------------------------------------------------------------------------------

export const updateMetadataRequestSchema = z.object({
  controllerId: int,
  controllerEpoch: int,
  /** Live brokers. */
  brokers: z.array(brokerInfoSchema),
  /** Registered brokers that are not alive. */
  offlineBrokers: z.array(brokerInfoSchema).default([]),
  topics: z.array(
    z.object({
      name: z.string(),
      topicId: z.string(),
      replicationFactor: int,
      config: topicConfigRecord.default({}),
      partitions: z.array(partitionMetadataSchema.extend({ partitionEpoch: int.default(0) })),
    }),
  ),
});
export type UpdateMetadataRequest = z.input<typeof updateMetadataRequestSchema>;

export const updateMetadataResponseSchema = z.object({ errorCode });
export type UpdateMetadataResponse = z.output<typeof updateMetadataResponseSchema>;

// AlterPartition (14) --------------------------------------------------------------------------------
// The leader proposes an ISR change; the controller writes it only if the leader epoch and partition epoch
// still match, so proposals built on stale state are rejected.

export const alterPartitionRequestSchema = z.object({
  brokerId: int,
  topic: z.string(),
  partition: int,
  leaderEpoch: int,
  partitionEpoch: int,
  newIsr: z.array(int),
});
export type AlterPartitionRequest = z.input<typeof alterPartitionRequestSchema>;

export const alterPartitionResponseSchema = z.object({
  errorCode,
  errorMessage: z.string().nullable().default(null),
  /** The partition's state after the request (current state when it was rejected). */
  leader: int.default(-1),
  leaderEpoch: int.default(-1),
  isr: z.array(int).default([]),
  partitionEpoch: int.default(-1),
});
export type AlterPartitionResponse = z.output<typeof alterPartitionResponseSchema>;

// OffsetsForLeaderEpoch (15) -------------------------------------------------------------------------
// A follower asks where its latest leader epoch ends on the leader, and truncates there.

export const offsetsForLeaderEpochRequestSchema = z.object({
  replicaId: int,
  topics: z.array(
    z.object({
      topic: z.string(),
      partitions: z.array(z.object({ partition: int, currentLeaderEpoch: int, leaderEpoch: int })),
    }),
  ),
});
export type OffsetsForLeaderEpochRequest = z.input<typeof offsetsForLeaderEpochRequestSchema>;

export const offsetsForLeaderEpochResponseSchema = z.object({
  errorCode,
  topics: z.array(
    z.object({
      topic: z.string(),
      partitions: z.array(
        z.object({
          partition: int,
          errorCode,
          /** The largest epoch at or below the requested one, or −1. */
          leaderEpoch: int,
          /** Where that epoch ends on the leader, or −1. */
          endOffset: int,
        }),
      ),
    }),
  ),
});
export type OffsetsForLeaderEpochResponse = z.output<typeof offsetsForLeaderEpochResponseSchema>;

// Consumer groups (6-11). The active controller coordinates every group; generations fence zombie members.

export const findCoordinatorRequestSchema = z.object({ groupId: z.string().min(1) });
export type FindCoordinatorRequest = z.input<typeof findCoordinatorRequestSchema>;

export const findCoordinatorResponseSchema = z.object({
  errorCode,
  coordinator: brokerInfoSchema.nullable().default(null),
});
export type FindCoordinatorResponse = z.output<typeof findCoordinatorResponseSchema>;

export const groupAssignmentSchema = z.array(z.object({ topic: z.string(), partitions: z.array(int) }));
export type GroupAssignment = z.output<typeof groupAssignmentSchema>;

export const joinGroupRequestSchema = z.object({
  groupId: z.string().min(1),
  /** Empty for a new member; the coordinator assigns one. */
  memberId: z.string().default(''),
  clientId: z.string().default('consumer'),
  sessionTimeoutMs: int.min(1),
  rebalanceTimeoutMs: int.min(1),
  topics: z.array(z.string()).min(1),
  assignor: z.enum(['range', 'roundrobin']).default('range'),
});
export type JoinGroupRequest = z.input<typeof joinGroupRequestSchema>;

export const joinGroupResponseSchema = z.object({
  errorCode,
  generation: int.default(-1),
  memberId: z.string().default(''),
  members: z.array(z.string()).default([]),
  assignment: groupAssignmentSchema.default([]),
});
export type JoinGroupResponse = z.output<typeof joinGroupResponseSchema>;

export const heartbeatRequestSchema = z.object({
  groupId: z.string().min(1),
  memberId: z.string(),
  generation: int,
});
export type HeartbeatRequest = z.input<typeof heartbeatRequestSchema>;

export const heartbeatResponseSchema = z.object({ errorCode });
export type HeartbeatResponse = z.output<typeof heartbeatResponseSchema>;

export const leaveGroupRequestSchema = z.object({ groupId: z.string().min(1), memberId: z.string() });
export type LeaveGroupRequest = z.input<typeof leaveGroupRequestSchema>;

export const leaveGroupResponseSchema = z.object({ errorCode });
export type LeaveGroupResponse = z.output<typeof leaveGroupResponseSchema>;

export const offsetCommitRequestSchema = z.object({
  groupId: z.string().min(1),
  /** Empty with generation −1 for a standalone commit to a group with no active members. */
  memberId: z.string().default(''),
  generation: int.default(-1),
  offsets: z.array(
    z.object({
      topic: z.string(),
      partition: int,
      /** The next offset to read. */
      offset: int.min(0),
      metadata: z.string().nullable().default(null),
    }),
  ),
});
export type OffsetCommitRequest = z.input<typeof offsetCommitRequestSchema>;

export const offsetCommitResponseSchema = z.object({
  errorCode,
  results: z.array(z.object({ topic: z.string(), partition: int, errorCode })).default([]),
});
export type OffsetCommitResponse = z.output<typeof offsetCommitResponseSchema>;

export const offsetFetchRequestSchema = z.object({
  groupId: z.string().min(1),
  /** null for every partition the group has committed. */
  partitions: z
    .array(z.object({ topic: z.string(), partition: int }))
    .nullable()
    .default(null),
});
export type OffsetFetchRequest = z.input<typeof offsetFetchRequestSchema>;

export const offsetFetchResponseSchema = z.object({
  errorCode,
  offsets: z
    .array(
      z.object({
        topic: z.string(),
        partition: int,
        /** −1 when nothing is committed. */
        offset: int,
        metadata: z.string().nullable(),
      }),
    )
    .default([]),
});
export type OffsetFetchResponse = z.output<typeof offsetFetchResponseSchema>;

// InitProducerId (16): the controller hands out producer ids from PostgreSQL's producer_id_seq.

export const initProducerIdRequestSchema = z.object({
  /** Reserved for transactions (a stretch goal); null for now. */
  transactionalId: z.string().nullable().default(null),
});
export type InitProducerIdRequest = z.input<typeof initProducerIdRequestSchema>;

export const initProducerIdResponseSchema = z.object({
  errorCode,
  /** An int64 in PostgreSQL; JSON numbers hold it exactly up to 2^53. */
  producerId: int.min(-1).default(-1),
  producerEpoch: int.min(-1).default(-1),
});
export type InitProducerIdResponse = z.output<typeof initProducerIdResponseSchema>;

// DescribeGroups (17): the coordinator lists groups with their state, generation and members (ADR 0008).

export const describeGroupsRequestSchema = z.object({
  /** null means every group the coordinator knows about or that has committed offsets. */
  groupIds: z.array(z.string()).nullable().default(null),
});
export type DescribeGroupsRequest = z.input<typeof describeGroupsRequestSchema>;

export const groupMemberDescriptionSchema = z.object({
  memberId: z.string(),
  clientId: z.string(),
  assignment: groupAssignmentSchema,
});

export const groupDescriptionSchema = z.object({
  groupId: z.string(),
  /** Empty, PreparingRebalance or Stable. A group known only from committed offsets is Empty. */
  state: z.string(),
  generation: int,
  members: z.array(groupMemberDescriptionSchema),
});
export type DescribedGroup = z.output<typeof groupDescriptionSchema>;

export const describeGroupsResponseSchema = z.object({
  errorCode,
  groups: z.array(groupDescriptionSchema).default([]),
});
export type DescribeGroupsResponse = z.output<typeof describeGroupsResponseSchema>;

// Controller quorum (Phase 9, ADR 0006). RaftVote (18), RaftAppend (19) and RaftInstallSnapshot (20) carry
// Raft's RPCs between controller voters; BrokerHeartbeat (21) replaces the Redis heartbeat keys.

export const raftVoteRequestSchema = z.object({
  term: int,
  candidateId: z.string(),
  lastLogIndex: int,
  lastLogTerm: int,
  preVote: z.boolean().optional(),
});
export type RaftVoteRequest = z.output<typeof raftVoteRequestSchema>;

export const raftVoteResponseSchema = z.object({
  errorCode,
  term: int.default(0),
  voteGranted: z.boolean().default(false),
});
export type RaftVoteResponse = z.output<typeof raftVoteResponseSchema>;

const raftEntrySchema = z.object({ term: int, command: z.unknown() });

export const raftAppendRequestSchema = z.object({
  term: int,
  leaderId: z.string(),
  prevLogIndex: int,
  prevLogTerm: int,
  entries: z.array(raftEntrySchema),
  leaderCommit: int,
});
export type RaftAppendRequest = z.output<typeof raftAppendRequestSchema>;

export const raftAppendResponseSchema = z.object({
  errorCode,
  term: int.default(0),
  success: z.boolean().default(false),
  matchIndex: int.default(0),
});
export type RaftAppendResponse = z.output<typeof raftAppendResponseSchema>;

export const raftInstallSnapshotRequestSchema = z.object({
  term: int,
  leaderId: z.string(),
  lastIncludedIndex: int,
  lastIncludedTerm: int,
  data: z.unknown(),
});
export type RaftInstallSnapshotRequest = z.output<typeof raftInstallSnapshotRequestSchema>;

export const raftInstallSnapshotResponseSchema = z.object({
  errorCode,
  term: int.default(0),
  matchIndex: int.default(0),
});
export type RaftInstallSnapshotResponse = z.output<typeof raftInstallSnapshotResponseSchema>;

export const brokerHeartbeatRequestSchema = z.object({
  brokerId: int,
  host: z.string(),
  port: int,
  /** New on every broker start, so a restart within one session timeout is still noticed. */
  incarnation: z.string(),
  /** Sent once on a clean shutdown, so the controller sees the broker leave at once. */
  leaving: z.boolean().default(false),
});
export type BrokerHeartbeatRequest = z.input<typeof brokerHeartbeatRequestSchema>;

export const brokerHeartbeatResponseSchema = z.object({
  errorCode,
  /** The quorum's current leader, or -1 while there is none. */
  controllerId: int.default(-1),
});
export type BrokerHeartbeatResponse = z.output<typeof brokerHeartbeatResponseSchema>;
