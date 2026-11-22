import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Redis } from 'ioredis';
import pg from 'pg';
import { Broker, type BrokerConfigInput } from '@tributary/broker';
import { waitFor } from '@tributary/common';
import { runMigrations, type ControllerTimings } from '@tributary/controller';
import { createTestDatabase, type TestDatabase } from './pg.js';

export const redisUrl = process.env.TRIB_REDIS_URL ?? 'redis://localhost:6379';

/** Short timings so tests finish quickly; the shape of the protocol is the same as with the defaults. */
export const FAST_CONTROLLER_TIMINGS: ControllerTimings = {
  leaseMs: 3_000,
  leaseRenewMs: 500,
  electionIntervalMs: 300,
  livenessCheckMs: 250,
  requestTimeoutMs: 3_000,
};

export interface ClusterOptions {
  brokers?: number;
  /** Defaults to FAST_CONTROLLER_TIMINGS; pass the real defaults to test them. */
  controller?: Partial<ControllerTimings>;
  heartbeatIntervalMs?: number;
  heartbeatTtlMs?: number;
  /** Replication settings; defaults to short lag and wait times. */
  replication?: Partial<NonNullable<BrokerConfigInput['replication']>>;
  /** Extra settings for every broker. */
  brokerConfig?: Partial<BrokerConfigInput>;
}

/** Short replication timings for tests. */
export const FAST_REPLICATION = { lagTimeMaxMs: 1_500, fetchMaxWaitMs: 200 };

/**
 * A cluster of in-process brokers sharing a throwaway PostgreSQL database and a private Redis key prefix,
 * each on a random port with its own temporary data directory.
 */
export class TestCluster {
  readonly brokers = new Map<number, Broker>();
  private readonly dataDirs = new Map<number, string>();

  private constructor(
    readonly db: TestDatabase,
    readonly redisPrefix: string,
    readonly redis: Redis,
    private readonly brokerConfig: BrokerConfigInput,
  ) {}

  static async start(options: ClusterOptions = {}): Promise<TestCluster> {
    const db = await createTestDatabase();
    const pool = new pg.Pool({ connectionString: db.url, max: 1 });
    await runMigrations(pool);
    await pool.end();
    const redisPrefix = `trib-test-${randomBytes(5).toString('hex')}`;
    const redis = new Redis(redisUrl, { maxRetriesPerRequest: 2 });
    const cluster = new TestCluster(db, redisPrefix, redis, {
      pgUrl: db.url,
      redisUrl,
      redisPrefix,
      port: 0,
      runMigrations: false,
      heartbeatIntervalMs: options.heartbeatIntervalMs ?? 300,
      heartbeatTtlMs: options.heartbeatTtlMs ?? 1_500,
      controller: { ...FAST_CONTROLLER_TIMINGS, ...options.controller },
      replication: { ...FAST_REPLICATION, ...options.replication },
      ...options.brokerConfig,
    });
    try {
      for (let id = 1; id <= (options.brokers ?? 3); id++) await cluster.startBroker(id);
      await cluster.waitForController();
    } catch (err) {
      await cluster.stop();
      throw err;
    }
    return cluster;
  }

  async startBroker(id: number, extra: Partial<BrokerConfigInput> = {}): Promise<Broker> {
    let dataDir = this.dataDirs.get(id);
    if (!dataDir) {
      dataDir = await mkdtemp(join(tmpdir(), `trib-b${id}-`));
      this.dataDirs.set(id, dataDir);
    }
    const broker = await Broker.start({ ...this.brokerConfig, ...extra, brokerId: id, dataDir });
    this.brokers.set(id, broker);
    return broker;
  }

  broker(id: number): Broker {
    const b = this.brokers.get(id);
    if (!b) throw new Error(`Broker ${id} is not running`);
    return b;
  }

  /** host:port of every running broker. */
  get bootstrap(): string {
    return [...this.brokers.values()].map((b) => `127.0.0.1:${b.port}`).join(',');
  }

  /** The broker currently acting as controller, if any. */
  activeController(): Broker | undefined {
    const active = [...this.brokers.values()].filter((b) => b.controller.isActive);
    return active.length === 1 ? active[0] : undefined;
  }

  /**
   * Waits until exactly one broker is controller and every running broker's metadata names it and lists
   * every running broker as live.
   */
  async waitForController(timeoutMs = 30_000): Promise<Broker> {
    return waitFor(
      () => {
        const controller = this.activeController();
        if (!controller) return undefined;
        const running = this.brokers.size;
        for (const b of this.brokers.values()) {
          if (b.metadata.controllerId !== controller.brokerId) return undefined;
          if (b.metadata.controllerEpoch !== controller.controller.controllerEpoch) return undefined;
          if (b.metadata.brokers().length !== running) return undefined;
        }
        return controller;
      },
      { timeoutMs, message: 'a controller that every broker agrees on' },
    );
  }

  /** Waits until every running broker hosts its replicas of `topic` and agrees on the leaders. */
  async waitForTopic(topic: string, partitions: number, timeoutMs = 20_000): Promise<void> {
    await waitFor(
      () => {
        for (const b of this.brokers.values()) {
          const t = b.metadata.topic(topic);
          if (!t || t.partitions.length !== partitions) return false;
          for (const p of t.partitions) {
            if (p.replicas.includes(b.brokerId) && !b.replicas.get(topic, p.partition)) return false;
          }
        }
        return true;
      },
      { timeoutMs, message: `topic ${topic} on every broker` },
    );
  }

  /** Simulates a crash: no lease release, no heartbeat removal, no clean-shutdown marker. */
  async killBroker(id: number): Promise<void> {
    await this.broker(id).crash();
    this.brokers.delete(id);
  }

  async stopBroker(id: number): Promise<void> {
    await this.broker(id).stop();
    this.brokers.delete(id);
  }

  /** Starts a stopped or killed broker again with the same data directory. */
  async restartBroker(id: number): Promise<Broker> {
    if (this.brokers.has(id)) await this.stopBroker(id);
    return this.startBroker(id);
  }

  async stop(): Promise<void> {
    for (const id of [...this.brokers.keys()]) {
      try {
        await this.stopBroker(id);
      } catch {
        // keep tearing down
      }
    }
    let cursor = '0';
    do {
      const [next, keys] = await this.redis.scan(cursor, 'MATCH', `${this.redisPrefix}:*`, 'COUNT', 100);
      cursor = next;
      if (keys.length > 0) await this.redis.del(...keys);
    } while (cursor !== '0');
    await this.redis.quit();
    await this.db.drop();
    for (const dir of this.dataDirs.values()) await rm(dir, { recursive: true, force: true });
  }
}

export function startCluster(options: ClusterOptions = {}): Promise<TestCluster> {
  return TestCluster.start(options);
}
