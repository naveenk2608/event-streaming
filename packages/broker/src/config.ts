import { z } from 'zod';
import { envBoolean, envInt } from '@tributary/common';
import {
  DEFAULT_CONTROLLER_TIMINGS,
  DEFAULT_PG_URL,
  DEFAULT_RAFT_QUORUM_TIMINGS,
  DEFAULT_REDIS_URL,
} from '@tributary/controller';
import { DEFAULT_MAX_FRAME_BYTES } from '@tributary/protocol';
import { logConfigSchema } from '@tributary/storage';

const controllerTimingsSchema = z.object({
  leaseMs: envInt.positive().default(DEFAULT_CONTROLLER_TIMINGS.leaseMs),
  leaseRenewMs: envInt.positive().default(DEFAULT_CONTROLLER_TIMINGS.leaseRenewMs),
  electionIntervalMs: envInt.positive().default(DEFAULT_CONTROLLER_TIMINGS.electionIntervalMs),
  livenessCheckMs: envInt.positive().default(DEFAULT_CONTROLLER_TIMINGS.livenessCheckMs),
  requestTimeoutMs: envInt.positive().default(DEFAULT_CONTROLLER_TIMINGS.requestTimeoutMs),
});

const raftSchema = z.object({
  electionMinMs: envInt.positive().default(DEFAULT_RAFT_QUORUM_TIMINGS.electionMinMs),
  electionMaxMs: envInt.positive().default(DEFAULT_RAFT_QUORUM_TIMINGS.electionMaxMs),
  heartbeatMs: envInt.positive().default(DEFAULT_RAFT_QUORUM_TIMINGS.heartbeatMs),
  snapshotThreshold: envInt.positive().default(DEFAULT_RAFT_QUORUM_TIMINGS.snapshotThreshold),
  proposeTimeoutMs: envInt.positive().default(DEFAULT_RAFT_QUORUM_TIMINGS.proposeTimeoutMs),
  rpcTimeoutMs: envInt.positive().default(DEFAULT_RAFT_QUORUM_TIMINGS.rpcTimeoutMs),
});

/** "1@host:port,2@host:port,3@host:port" → voters (Kafka's controller.quorum.voters). */
export function parseQuorumVoters(value: string): { brokerId: number; host: string; port: number }[] {
  return value
    .split(',')
    .map((v) => v.trim())
    .filter((v) => v.length > 0)
    .map((v) => {
      const match = /^(\d+)@(.+):(\d+)$/.exec(v);
      if (!match) throw new Error(`Invalid controller quorum voter "${v}"; expected id@host:port`);
      return { brokerId: Number(match[1]), host: match[2] as string, port: Number(match[3]) };
    });
}

const replicationSchema = z.object({
  /** replica.lag.time.max.ms: how long a follower may go without catching up before it leaves the ISR. */
  lagTimeMaxMs: envInt.positive().default(10_000),
  /** replica.fetch.max.wait.ms: long-poll wait for follower fetches. */
  fetchMaxWaitMs: envInt.positive().default(500),
  /** Bytes per follower fetch. */
  fetchMaxBytes: envInt.positive().default(10 * 1024 * 1024),
  /** min.insync.replicas default; a topic can override it. Capped at the replication factor (ADR 0004). */
  minInsyncReplicas: envInt.positive().default(2),
  /**
   * How a follower finds where its log diverges from a new leader: leader-epoch truncation (safe), or the
   * older truncate-to-high-watermark rule, kept so a test can reproduce the double-failure case it loses.
   */
  truncation: z.enum(['leaderEpoch', 'highWatermark']).default('leaderEpoch'),
});

/** Broker settings, loaded from TRIB_* environment variables (see loadConfig) or passed in by tests. */
export const brokerConfigSchema = z.object({
  brokerId: envInt.min(0).default(1),
  /** Address to bind; 0.0.0.0 inside containers. */
  host: z.string().default('127.0.0.1'),
  /** Client port; broker N uses 909N in Docker Compose. 0 picks a random free port. */
  port: envInt.min(0).max(65535).default(9091),
  /** Prometheus scrape port. 0 picks a random free port (Compose assigns 9401-9403). */
  metricsPort: envInt.min(0).max(65535).default(0),
  /** Address other brokers and clients use to reach this broker; defaults to host. */
  advertisedHost: z.string().optional(),
  dataDir: z.string().default('./data/broker-1'),
  /**
   * How the controller is chosen and where metadata lives: `lease` (the core plan: a Redis lease, Redis
   * heartbeats, PostgreSQL) or `raft` (Phase 9: an embedded Raft controller quorum, no PostgreSQL or Redis).
   */
  controllerMode: z.enum(['lease', 'raft']).default('lease'),
  /** Raft mode: the controller voters as id@host:port, comma-separated. Every broker gets the same list. */
  controllerQuorumVoters: z.string().default(''),
  /** Raft mode: quorum timings. */
  raft: raftSchema.default(raftSchema.parse({})),
  /** PostgreSQL: durable cluster metadata and committed offsets (lease mode). */
  pgUrl: z.string().default(DEFAULT_PG_URL),
  /** Redis: controller lease and heartbeats (lease mode). */
  redisUrl: z.string().default(DEFAULT_REDIS_URL),
  /** Prefix of every Redis key; `trib` gives the names in docs/PLAN.md. */
  redisPrefix: z.string().default('trib'),
  /** Apply pending SQL migrations at startup (serialised by an advisory lock). */
  runMigrations: envBoolean.default(true),
  /** Heartbeat refresh interval and TTL (2 s and 6 s in the plan); in Raft mode the TTL is the session timeout. */
  heartbeatIntervalMs: envInt.positive().default(2_000),
  heartbeatTtlMs: envInt.positive().default(6_000),
  controller: controllerTimingsSchema.default(controllerTimingsSchema.parse({})),
  replication: replicationSchema.default(replicationSchema.parse({})),
  /** socket.request.max.bytes */
  socketRequestMaxBytes: envInt.positive().default(DEFAULT_MAX_FRAME_BYTES),
  /** Requests read from one connection but not yet answered before the broker stops reading. */
  maxInflightRequestsPerConnection: envInt.positive().default(100),
  /** default.replication.factor */
  defaultReplicationFactor: envInt.positive().default(3),
  /** Defaults for every partition log; topics override them with their own config. */
  log: logConfigSchema.default(logConfigSchema.parse({})),
  /**
   * Test only (chaos tests): after passing its lease check for this controller action, the controller logs
   * "test pause point reached" and waits testPauseMs, so a test can `docker pause` it right there.
   */
  testPauseAction: z.string().optional(),
  testPauseMs: envInt.nonnegative().default(0),
});

export type BrokerConfig = z.output<typeof brokerConfigSchema>;
export type BrokerConfigInput = z.input<typeof brokerConfigSchema>;
