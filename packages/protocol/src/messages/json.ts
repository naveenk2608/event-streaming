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
});
export type TopicMetadata = z.output<typeof topicMetadataSchema>;

export const metadataResponseSchema = z.object({
  errorCode,
  /** −1 when no controller is known. */
  controllerId: int,
  controllerEpoch: int,
  brokers: z.array(brokerInfoSchema),
  topics: z.array(topicMetadataSchema),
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
