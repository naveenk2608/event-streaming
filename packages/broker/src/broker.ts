import { createServer, type AddressInfo, type Server, type Socket } from 'node:net';
import { Redis } from 'ioredis';
import pg from 'pg';
import { createLogger, delay, SerialQueue, type Logger } from '@tributary/common';
import {
  BrokerHeartbeat,
  Controller,
  MetadataStore,
  parseTopicConfig,
  redisKeys,
  runMigrations,
  type CreateTopicSpec,
  type RedisKeys,
  type TopicConfig,
} from '@tributary/controller';
import {
  ErrorCode,
  type CreateTopicsResponse,
  type LeaderAndIsrResponse,
  type UpdateMetadataResponse,
} from '@tributary/protocol';
import type { leaderAndIsrRequestSchema, updateMetadataRequestSchema } from '@tributary/protocol';
import { LogManager } from '@tributary/storage';
import type { z } from 'zod';
import { brokerConfigSchema, type BrokerConfig, type BrokerConfigInput } from './config.js';
import { ClientConnection } from './connection.js';
import { ConnectionPoolTransport } from './controller-transport.js';
import { createRequestHandler, type BrokerRuntime } from './handlers.js';
import { MetadataCache, type CachedTopic } from './metadata/metadata-cache.js';
import { Partition } from './partition.js';
import { ReplicaManager } from './replica-manager.js';
import { toLogConfig } from './topic-log-config.js';

type LeaderAndIsr = z.output<typeof leaderAndIsrRequestSchema>;
type UpdateMetadata = z.output<typeof updateMetadataRequestSchema>;

export interface BrokerStartOptions {
  logger?: Logger;
}

/**
 * A broker in a cluster: partition logs, a metadata cache fed by the controller, heartbeats into Redis,
 * and the controller code, which runs here while this broker holds the lease.
 */
export class Broker {
  private readonly connections = new Set<ClientConnection>();
  private server: Server | undefined;
  private stopped = false;
  private highestControllerEpoch = 0;
  private readonly controlQueue = new SerialQueue();
  readonly metadata = new MetadataCache();
  readonly replicas: ReplicaManager;
  readonly controller: Controller;
  private readonly heartbeat: BrokerHeartbeat;
  private readonly transport: ConnectionPoolTransport;
  readonly keys: RedisKeys;

  private constructor(
    readonly config: BrokerConfig,
    readonly logger: Logger,
    readonly logs: LogManager,
    readonly store: MetadataStore,
    private readonly pool: pg.Pool,
    readonly redis: Redis,
  ) {
    this.replicas = new ReplicaManager(config.brokerId, this.metadata, logger);
    this.keys = redisKeys(config.redisPrefix);
    this.transport = new ConnectionPoolTransport(`controller-${config.brokerId}`);
    this.heartbeat = new BrokerHeartbeat(
      redis,
      this.keys,
      config.brokerId,
      config.heartbeatIntervalMs,
      config.heartbeatTtlMs,
      logger,
    );
    this.controller = new Controller({
      brokerId: config.brokerId,
      store,
      redis,
      keys: this.keys,
      transport: this.transport,
      logger: logger.child({ component: 'controller' }),
      timings: config.controller,
      defaultReplicationFactor: config.defaultReplicationFactor,
    });
    const { testPauseAction, testPauseMs } = config;
    if (testPauseAction && testPauseMs > 0) {
      this.controller.testHooks.beforeAction = async (action) => {
        if (action !== testPauseAction) return;
        logger.warn({ action, testPauseMs }, 'test pause point reached');
        await delay(testPauseMs);
      };
    }
  }

  static async start(input: BrokerConfigInput = {}, options: BrokerStartOptions = {}): Promise<Broker> {
    const config = brokerConfigSchema.parse(input);
    const logger =
      options.logger ?? createLogger({ name: 'broker', bindings: { brokerId: config.brokerId } });
    const pool = new pg.Pool({ connectionString: config.pgUrl, max: 5 });
    pool.on('error', (err) => logger.warn({ err }, 'idle PostgreSQL client error'));
    const redis = new Redis(config.redisUrl, { maxRetriesPerRequest: 2, lazyConnect: true });
    redis.on('error', (err) => logger.debug({ err }, 'Redis connection error'));
    try {
      await redis.connect();
      if (config.runMigrations) await runMigrations(pool, { logger });
    } catch (err) {
      redis.disconnect();
      await pool.end();
      throw err;
    }
    const store = new MetadataStore(pool);
    const logs = await LogManager.open(config.dataDir, { config: config.log, logger });
    const broker = new Broker(config, logger, logs, store, pool, redis);
    await broker.listen();
    await store.registerBroker(config.brokerId, broker.advertisedHost, broker.port);
    broker.highestControllerEpoch = await store.controllerEpoch();
    await broker.loadMetadataFromStore();
    await broker.heartbeat.start();
    broker.controller.start();
    logs.startRetention();
    logger.info({ port: broker.port, dataDir: config.dataDir }, 'broker started');
    return broker;
  }

  get brokerId(): number {
    return this.config.brokerId;
  }

  get port(): number {
    return (this.server?.address() as AddressInfo | null)?.port ?? this.config.port;
  }

  get advertisedHost(): string {
    return this.config.advertisedHost ?? (this.config.host === '0.0.0.0' ? '127.0.0.1' : this.config.host);
  }

  /** A starting broker loads metadata from PostgreSQL once, then follows the controller's UpdateMetadata. */
  private async loadMetadataFromStore(): Promise<void> {
    const [brokers, state, holder] = await Promise.all([
      this.store.listBrokers(),
      this.store.loadState(),
      this.redis.get(this.keys.controller),
    ]);
    const topics: CachedTopic[] = state.topics.map((t) => ({
      name: t.name,
      topicId: t.topicId,
      replicationFactor: t.replicationFactor,
      config: t.config,
      partitions: state.partitions
        .filter((p) => p.topic === t.name)
        .map((p) => ({
          partition: p.partition,
          errorCode: ErrorCode.NONE,
          leader: p.leader,
          leaderEpoch: p.leaderEpoch,
          replicas: p.replicas,
          isr: p.isr,
        })),
    }));
    this.metadata.update({
      controllerId: holder === null ? -1 : Number(holder),
      controllerEpoch: this.highestControllerEpoch,
      brokers,
      topics,
    });
  }

  /** Rejects controller requests from an epoch older than the newest seen; returns false if stale. */
  private acceptControllerEpoch(epoch: number): boolean {
    if (epoch < this.highestControllerEpoch) {
      this.logger.warn(
        { epoch, highest: this.highestControllerEpoch },
        'rejected request from a stale controller',
      );
      return false;
    }
    this.highestControllerEpoch = epoch;
    return true;
  }

  /** LeaderAndIsr: lead or follow these partitions at these leader epochs; delete the listed replicas. */
  applyLeaderAndIsr(req: LeaderAndIsr): Promise<LeaderAndIsrResponse> {
    return this.controlQueue.run(async () => {
      if (!this.acceptControllerEpoch(req.controllerEpoch)) {
        return { errorCode: ErrorCode.STALE_CONTROLLER_EPOCH, partitions: [] };
      }
      const results: LeaderAndIsrResponse['partitions'] = [];
      for (const p of req.partitions) {
        if (!p.replicas.includes(this.brokerId)) continue;
        const existing = this.replicas.get(p.topic, p.partition);
        const state = {
          leader: p.leader,
          leaderEpoch: p.leaderEpoch,
          replicas: p.replicas,
          isr: p.isr,
          partitionEpoch: p.partitionEpoch,
        };
        if (existing && p.leaderEpoch < existing.leaderEpoch) {
          results.push({ topic: p.topic, partition: p.partition, errorCode: ErrorCode.FENCED_LEADER_EPOCH });
          continue;
        }
        let config: TopicConfig = {};
        try {
          config = parseTopicConfig(p.config);
        } catch (err) {
          this.logger.warn({ err, topic: p.topic }, 'ignoring invalid topic config');
        }
        if (existing) {
          existing.log.updateConfig(toLogConfig(config));
          existing.updateState(state);
        } else {
          const log = await this.logs.getOrCreate(p.topic, p.partition, toLogConfig(config));
          this.replicas.add(
            new Partition(p.topic, p.partition, log, this.brokerId, state, this.replicas.hooks),
          );
        }
        results.push({ topic: p.topic, partition: p.partition, errorCode: ErrorCode.NONE });
      }
      for (const d of req.deletePartitions) {
        this.replicas.remove(d.topic, d.partition);
        await this.logs.delete(d.topic, d.partition);
      }
      return { errorCode: ErrorCode.NONE, partitions: results };
    });
  }

  /** UpdateMetadata: replace the metadata cache with the controller's snapshot. */
  applyUpdateMetadata(req: UpdateMetadata): Promise<UpdateMetadataResponse> {
    return this.controlQueue.run(async () => {
      if (!this.acceptControllerEpoch(req.controllerEpoch))
        return { errorCode: ErrorCode.STALE_CONTROLLER_EPOCH };
      this.metadata.update({
        controllerId: req.controllerId,
        controllerEpoch: req.controllerEpoch,
        brokers: req.brokers,
        topics: req.topics.map((t) => ({
          name: t.name,
          topicId: t.topicId,
          replicationFactor: t.replicationFactor,
          config: t.config as TopicConfig,
          partitions: t.partitions.map((p) => ({
            partition: p.partition,
            errorCode: p.errorCode,
            leader: p.leader,
            leaderEpoch: p.leaderEpoch,
            replicas: p.replicas,
            isr: p.isr,
          })),
        })),
      });
      return { errorCode: ErrorCode.NONE };
    });
  }

  private routeToController(
    fn: (c: Controller) => Promise<CreateTopicsResponse>,
  ): Promise<CreateTopicsResponse> {
    if (!this.controller.isActive)
      return Promise.resolve({ errorCode: ErrorCode.NOT_CONTROLLER, topics: [] });
    return fn(this.controller);
  }

  private async listen(): Promise<void> {
    const runtime: BrokerRuntime = {
      brokerId: this.brokerId,
      logger: this.logger,
      metadata: this.metadata,
      replicas: this.replicas,
      createTopics: (req) => this.routeToController((c) => c.createTopics(req.topics as CreateTopicSpec[])),
      deleteTopics: (req) => this.routeToController((c) => c.deleteTopics(req.topics)),
      leaderAndIsr: (req) => this.applyLeaderAndIsr(req),
      updateMetadata: (req) => this.applyUpdateMetadata(req),
    };
    const handler = createRequestHandler(runtime);
    const server = createServer((socket: Socket) => {
      if (this.stopped) {
        socket.destroy();
        return;
      }
      const conn = new ClientConnection(socket, handler, {
        maxFrameBytes: this.config.socketRequestMaxBytes,
        maxInflight: this.config.maxInflightRequestsPerConnection,
        logger: this.logger,
      });
      this.connections.add(conn);
      socket.on('close', () => this.connections.delete(conn));
    });
    this.server = server;
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(this.config.port, this.config.host, () => {
        server.off('error', reject);
        resolve();
      });
    });
  }

  private async closeNetwork(): Promise<void> {
    const server = this.server;
    const closed = server ? new Promise<void>((resolve) => server.close(() => resolve())) : Promise.resolve();
    this.replicas.fetchPurgatory.completeAll();
    for (const conn of this.connections) conn.close();
    await closed;
    await this.transport.close();
  }

  /** Graceful stop: leave the cluster (heartbeat key removed, lease released), then close everything. */
  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    await this.heartbeat.stop(true).catch(() => undefined);
    await this.controller.stop();
    await this.closeNetwork();
    await this.logs.close();
    await this.redis.quit().catch(() => undefined);
    await this.pool.end();
    this.logger.info('broker stopped');
  }

  /**
   * Simulated crash for tests: timers stop and sockets drop, but the heartbeat key and controller lease are
   * left to expire and no clean-shutdown marker is written.
   */
  async crash(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    this.controller.crash();
    await this.heartbeat.stop(false);
    await this.closeNetwork();
    await this.logs.close({ clean: false });
    this.redis.disconnect();
    await this.pool.end();
    this.logger.warn('broker crashed (simulated)');
  }
}
