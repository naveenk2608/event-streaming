import type { Redis } from 'ioredis';
import type { BrokerInfo } from '@tributary/protocol';
import { liveBrokers } from './heartbeat.js';
import { ControllerLease } from './lease.js';
import type { ClusterState, MetadataStore, PartitionRow, TopicRow } from './metadata-store.js';
import type { OffsetRecord } from './metadata-image.js';
import type { RedisKeys } from './redis-keys.js';

/**
 * Where the controller keeps its durable state. PostgreSQL (MetadataStore) or the controller quorum's
 * Raft log (RaftCoordination). Writes run inside `withControllerEpoch`, which refuses a stale epoch.
 */
export interface ControllerStore {
  loadState(): Promise<ClusterState>;
  withControllerEpoch<T>(epoch: number, fn: (tx: unknown) => Promise<T>): Promise<T>;
  insertTopic(tx: unknown, topic: TopicRow, partitions: PartitionRow[]): Promise<void>;
  deleteTopic(tx: unknown, name: string): Promise<boolean>;
  updatePartition(tx: unknown, row: PartitionRow, expectedEpoch: number): Promise<boolean>;
  commitOffsets(tx: unknown, groupId: string, offsets: readonly OffsetRecord[]): Promise<void>;
  fetchOffsets(
    groupId: string,
    partitions: readonly { topic: string; partition: number }[] | null,
  ): Promise<OffsetRecord[]>;
  listGroups(): Promise<string[]>;
  nextProducerId(): Promise<number>;
  /** The last generation a group reached under an earlier coordinator, when the store keeps it. */
  groupGeneration?(groupId: string): number | undefined;
  /** Keeps a group's generation across coordinator failovers, when the store supports it. */
  recordGroupGeneration?(epoch: number, groupId: string, generation: number): Promise<void>;
}

/** How one broker becomes the controller and knows it still is. */
export interface ControllerElection {
  /** Tries to become controller; resolves with its new, unique controller epoch, or undefined. */
  tryAcquire(): Promise<number | undefined>;
  /** How long to wait after a failed attempt. */
  retryDelayMs(): Promise<number>;
  /** Runs every renewIntervalMs while active; false means this broker is no longer the controller. */
  renew(): Promise<boolean>;
  readonly renewIntervalMs: number;
  /** Checked before every controller action, without I/O. */
  isHeld(): boolean;
  /** Graceful hand-over on stop. */
  release(): Promise<void>;
  /** Drops the claim locally, without telling anyone. */
  forget(): void;
}

/** Which brokers are registered, and the incarnation of each one that is alive right now. */
export interface ClusterMembership {
  snapshot(): Promise<{ brokers: BrokerInfo[]; live: Map<number, string> }>;
}

export interface ControllerCoordination {
  /** 'lease' (PostgreSQL and Redis) or 'raft' (the controller quorum). */
  readonly mode: 'lease' | 'raft';
  readonly store: ControllerStore;
  readonly election: ControllerElection;
  readonly membership: ClusterMembership;
  /** Tells admin API instances that metadata changed, where there is a channel for it. */
  publish?(event: Record<string, unknown>): void;
}

export interface LeaseCoordinationOptions {
  brokerId: number;
  store: MetadataStore;
  redis: Redis;
  keys: RedisKeys;
  leaseMs: number;
  leaseRenewMs: number;
  electionIntervalMs: number;
}

/** The core plan's coordination: a Redis lease, Redis heartbeats and PostgreSQL for durable state. */
export function leaseCoordination(options: LeaseCoordinationOptions): ControllerCoordination {
  const lease = new ControllerLease(
    options.redis,
    options.keys.controller,
    String(options.brokerId),
    options.leaseMs,
  );
  const election: ControllerElection = {
    renewIntervalMs: options.leaseRenewMs,
    async tryAcquire() {
      if (!(await lease.tryAcquire())) return undefined;
      return options.store.bumpControllerEpoch();
    },
    async retryDelayMs() {
      // Try again just after the current lease expires, so a dead controller is replaced within one lease.
      const ttl = await lease.keyTtlMs();
      return ttl > 0 && ttl < options.electionIntervalMs ? ttl + 5 : options.electionIntervalMs;
    },
    renew: () => lease.renew(),
    isHeld: () => lease.isHeld(),
    release: () => lease.release(),
    forget: () => lease.forget(),
  };
  return {
    mode: 'lease',
    store: options.store,
    election,
    membership: {
      async snapshot() {
        const brokers = await options.store.listBrokers();
        const live = await liveBrokers(
          options.redis,
          options.keys,
          brokers.map((b) => b.brokerId),
        );
        return { brokers, live };
      },
    },
    publish(event) {
      void options.redis.publish(options.keys.events, JSON.stringify(event)).catch(() => undefined);
    },
  };
}
