import { createServer, type AddressInfo, type Server, type Socket } from 'node:net';
import { join } from 'node:path';
import { Redis } from 'ioredis';
import pg from 'pg';
import { createLogger, delay, SerialQueue, type Logger } from '@tributary/common';
import {
  BrokerHeartbeat,
  Controller,
  FileRaftStorage,
  leaseCoordination,
  MetadataStore,
  parseTopicConfig,
  RaftCoordination,
  redisKeys,
  runMigrations,
  type ControllerCoordination,
  type CreateTopicSpec,
  type RedisKeys,
  type TopicConfig,
} from '@tributary/controller';
import {
  alterPartitionResponseSchema,
  ApiKey,
  decodeJson,
  encodeJson,
  ErrorCode,
  type AlterPartitionResponse,
  type BrokerInfo,
  type CreateTopicsResponse,
  type LeaderAndIsrResponse,
  type UpdateMetadataResponse,
} from '@tributary/protocol';
import type { leaderAndIsrRequestSchema, updateMetadataRequestSchema } from '@tributary/protocol';
import { LogManager } from '@tributary/storage';
import type { z } from 'zod';
import {
  brokerConfigSchema,
  parseQuorumVoters,
  type BrokerConfig,
  type BrokerConfigInput,
} from './config.js';
import { ClientConnection, type RequestHandler } from './connection.js';
import { ConnectionPoolTransport } from './controller-transport.js';
import { QuorumHeartbeat } from './quorum-heartbeat.js';
import { createRequestHandler, type BrokerRuntime } from './handlers.js';
import { MetadataCache, type CachedTopic } from './metadata/metadata-cache.js';
import { Partition, type PartitionState } from './partition.js';
import { ReplicaFetcherManager } from './replica-fetcher.js';
import { ReplicaManager } from './replica-manager.js';
import { BrokerMetrics } from './metrics.js';
import { toLogConfig } from './topic-log-config.js';

type LeaderAndIsr = z.output<typeof leaderAndIsrRequestSchema>;
type UpdateMetadata = z.output<typeof updateMetadataRequestSchema>;

export interface BrokerStartOptions {
  logger?: Logger;
}

/** The file in the data directory that holds this voter's Raft term, vote, log and snapshot. */
export const CONTROLLER_QUORUM_FILE = 'controller-quorum.json';

/**
 * A broker in a cluster: partition logs, a metadata cache fed by the controller, heartbeats, and the
 * controller code, which runs here while this broker holds the lease (lease mode) or leads the controller
 * quorum (Raft mode).
 */
export class Broker {
  private readonly connections = new Set<ClientConnection>();
  private server: Server | undefined;
  private stopped = false;
  private highestControllerEpoch = 0;
  private readonly controlQueue = new SerialQueue();
  readonly metadata = new MetadataCache();
  readonly replicas: ReplicaManager;
  readonly fetchers: ReplicaFetcherManager;
  readonly controller: Controller;
  readonly metrics: BrokerMetrics;
  private readonly heartbeat: BrokerHeartbeat | QuorumHeartbeat;
  private readonly transport: ConnectionPoolTransport;
  readonly keys: RedisKeys;
  /** Raft mode only: this broker's view of the controller quorum (a voter or not). */
  readonly quorum: RaftCoordination | undefined;
  private readonly metadataStore: MetadataStore | undefined;

  private constructor(
    readonly config: BrokerConfig,
    readonly logger: Logger,
    readonly logs: LogManager,
    store: MetadataStore | undefined,
    private readonly pool: pg.Pool | undefined,
    private readonly redisClient: Redis | undefined,
  ) {
    this.metadataStore = store;
    this.replicas = new ReplicaManager(config.brokerId, this.metadata, logger);
    this.metrics = new BrokerMetrics(
      () => {
        // Each partition is counted once across the cluster, so dashboards can sum over brokers:
        // under-replicated partitions by their leader, offline ones by the active controller.
        const led = this.replicas.all().filter((partition) => partition.isLeader);
        const offline = this.controller.isActive
          ? this.metadata
              .topics()
              .flatMap((topic) => topic.partitions)
              .filter((partition) => partition.leader < 0).length
          : 0;
        return {
          underReplicatedPartitions: led.filter(
            (partition) => partition.currentState.isr.length < partition.currentState.replicas.length,
          ).length,
          offlinePartitions: offline,
          fetchPurgatorySize: this.replicas.fetchPurgatory.size,
          producePurgatorySize: this.replicas.producePurgatory.size,
        };
      },
      logger.child({ component: 'metrics' }),
    );
    this.fetchers = new ReplicaFetcherManager({
      brokerId: config.brokerId,
      logger: logger.child({ component: 'replica-fetcher' }),
      fetchMaxWaitMs: config.replication.fetchMaxWaitMs,
      fetchMaxBytes: config.replication.fetchMaxBytes,
      truncation: config.replication.truncation,
    });
    this.keys = redisKeys(config.redisPrefix);
    this.transport = new ConnectionPoolTransport(`controller-${config.brokerId}`);
    let coordination: ControllerCoordination;
    if (config.controllerMode === 'raft') {
      const voters = parseQuorumVoters(config.controllerQuorumVoters);
      if (voters.length === 0) throw new Error('Raft mode needs controllerQuorumVoters (id@host:port,...)');
      this.quorum = new RaftCoordination({
        brokerId: config.brokerId,
        voters,
        transport: this.transport,
        storage: new FileRaftStorage(join(config.dataDir, CONTROLLER_QUORUM_FILE)),
        logger: logger.child({ component: 'controller-quorum' }),
        timings: config.raft,
        sessionTimeoutMs: config.heartbeatTtlMs,
      });
      coordination = this.quorum;
      this.heartbeat = new QuorumHeartbeat({
        brokerId: config.brokerId,
        address: () => ({ host: this.advertisedHost, port: this.port }),
        voters,
        coordination: this.quorum,
        transport: this.transport,
        intervalMs: config.heartbeatIntervalMs,
        requestTimeoutMs: config.raft.rpcTimeoutMs,
        logger,
      });
    } else {
      if (!store || !redisClient) throw new Error('Lease mode needs PostgreSQL and Redis');
      this.quorum = undefined;
      coordination = leaseCoordination({
        brokerId: config.brokerId,
        store,
        redis: redisClient,
        keys: this.keys,
        leaseMs: config.controller.leaseMs,
        leaseRenewMs: config.controller.leaseRenewMs,
        electionIntervalMs: config.controller.electionIntervalMs,
      });
      this.heartbeat = new BrokerHeartbeat(
        redisClient,
        this.keys,
        config.brokerId,
        config.heartbeatIntervalMs,
        config.heartbeatTtlMs,
        logger,
      );
    }
    this.controller = new Controller({
      brokerId: config.brokerId,
      coordination,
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
    if (config.controllerMode === 'raft') return Broker.startRaft(config, logger);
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
    try {
      await broker.listen();
      await broker.metrics.listen(config.host, config.metricsPort);
    } catch (err) {
      await broker.closeNetwork();
      await logs.close();
      await redis.quit();
      await pool.end();
      throw err;
    }
    await store.registerBroker(config.brokerId, broker.advertisedHost, broker.port);
    broker.highestControllerEpoch = await store.controllerEpoch();
    await broker.loadMetadataFromStore();
    await broker.heartbeat.start();
    broker.startBackground();
    return broker;
  }

  /**
   * Raft mode: no PostgreSQL or Redis. A voter starts its quorum member from its own file; every broker
   * then heartbeats to the voters and waits for the controller's UpdateMetadata.
   */
  private static async startRaft(config: BrokerConfig, logger: Logger): Promise<Broker> {
    const logs = await LogManager.open(config.dataDir, { config: config.log, logger });
    const broker = new Broker(config, logger, logs, undefined, undefined, undefined);
    try {
      await broker.listen();
      await broker.metrics.listen(config.host, config.metricsPort);
      await broker.quorum?.start();
    } catch (err) {
      broker.quorum?.stop();
      await broker.closeNetwork();
      await logs.close();
      throw err;
    }
    broker.highestControllerEpoch = broker.quorum?.image.controllerEpoch ?? 0;
    await broker.heartbeat.start();
    broker.startBackground();
    return broker;
  }

  private startBackground(): void {
    this.replicas.startIsrChecks(this.config.replication.lagTimeMaxMs);
    this.controller.start();
    // Compaction only reads committed records, so it works up to each partition's high watermark.
    this.logs.cleanableOffset = (topic, partition) => this.replicas.get(topic, partition)?.highWatermark;
    this.logs.startRetention();
    this.logger.info(
      { port: this.port, dataDir: this.config.dataDir, controllerMode: this.config.controllerMode },
      'broker started',
    );
  }

  /** The PostgreSQL metadata store (lease mode only). */
  get store(): MetadataStore {
    if (!this.metadataStore) throw new Error('This broker runs in Raft mode and has no PostgreSQL store');
    return this.metadataStore;
  }

  /** The Redis client (lease mode only). */
  get redis(): Redis {
    if (!this.redisClient) throw new Error('This broker runs in Raft mode and has no Redis client');
    return this.redisClient;
  }

  get brokerId(): number {
    return this.config.brokerId;
  }

  get port(): number {
    return (this.server?.address() as AddressInfo | null)?.port ?? this.config.port;
  }

  get metricsPort(): number {
    return this.metrics.port;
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
      const leaders = new Map<number, BrokerInfo>(req.liveLeaders.map((b) => [b.brokerId, b]));
      for (const p of req.partitions) {
        if (!p.replicas.includes(this.brokerId)) continue;
        const existing = this.replicas.get(p.topic, p.partition);
        const state: PartitionState = {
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
        const minInsync = config['min.insync.replicas'] ?? this.config.replication.minInsyncReplicas;
        let partition = existing;
        const epochChanged = !existing || existing.leaderEpoch !== p.leaderEpoch;
        if (existing) {
          const previousIsr = existing.currentState.isr;
          existing.log.updateConfig(toLogConfig(config));
          existing.setMinInsyncReplicas(minInsync);
          existing.updateState(state);
          // ISR changes are counted on the leader only, so the counters do not repeat per replica.
          if (p.leader === this.brokerId) this.metrics.recordIsrChange(previousIsr, p.isr);
        } else {
          const log = await this.logs.getOrCreate(p.topic, p.partition, toLogConfig(config));
          partition = new Partition(p.topic, p.partition, log, this.brokerId, state, {
            replicaLagTimeMaxMs: this.config.replication.lagTimeMaxMs,
            minInsyncReplicas: minInsync,
            proposeIsr: (part, newIsr) => this.proposeIsr(part, newIsr),
            hooks: this.replicas.hooks,
          });
          this.replicas.add(partition);
        }
        const part = partition as Partition;
        if (p.leader === this.brokerId || p.leader < 0) {
          this.fetchers.unassign(part.key);
        } else {
          const leader =
            leaders.get(p.leader) ?? this.metadata.brokers().find((b) => b.brokerId === p.leader);
          if (leader) this.fetchers.assign(part, leader, epochChanged);
          else
            this.logger.warn(
              { topic: p.topic, partition: p.partition, leader: p.leader },
              'leader address unknown',
            );
        }
        results.push({ topic: p.topic, partition: p.partition, errorCode: ErrorCode.NONE });
      }
      for (const d of req.deletePartitions) {
        this.fetchers.unassign(`${d.topic}:${d.partition}`);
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
        offlineBrokers: req.offlineBrokers,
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

  /**
   * Sends a leader's ISR proposal to the controller and applies the result. Rejections leave the state
   * alone: the next check proposes again, or the controller's next LeaderAndIsr settles it.
   */
  private async proposeIsr(partition: Partition, newIsr: number[]): Promise<void> {
    const state = partition.currentState;
    const controllerId = this.metadata.controllerId;
    const controller = this.metadata.brokers().find((b) => b.brokerId === controllerId);
    if (!controller) return;
    let res: AlterPartitionResponse;
    try {
      const body = await this.transport.send(
        controller,
        ApiKey.AlterPartition,
        encodeJson({
          brokerId: this.brokerId,
          topic: partition.topic,
          partition: partition.partition,
          leaderEpoch: state.leaderEpoch,
          partitionEpoch: state.partitionEpoch,
          newIsr,
        }),
        this.config.controller.requestTimeoutMs,
      );
      res = decodeJson(alterPartitionResponseSchema, body, 'AlterPartition response');
    } catch (err) {
      this.logger.debug({ err, partition: partition.key }, 'AlterPartition request failed');
      return;
    }
    const sameLeadership = res.leader === state.leader && res.leaderEpoch === partition.leaderEpoch;
    if ((res.errorCode === ErrorCode.NONE || res.errorCode === ErrorCode.INVALID_REQUEST) && sameLeadership) {
      if (res.partitionEpoch > partition.currentState.partitionEpoch) {
        this.metrics.recordIsrChange(partition.currentState.isr, res.isr);
        partition.updateState({
          ...partition.currentState,
          isr: res.isr,
          partitionEpoch: res.partitionEpoch,
        });
      }
    }
    if (res.errorCode !== ErrorCode.NONE) {
      this.logger.debug(
        { partition: partition.key, errorCode: res.errorCode, errorMessage: res.errorMessage },
        'AlterPartition rejected',
      );
    }
  }

  /** Runs a Raft RPC on this voter; a non-voter or a stopped quorum member answers NOT_CONTROLLER. */
  private async quorumCall<T extends object>(
    call: () => Promise<T>,
    empty: T,
  ): Promise<T & { errorCode: number }> {
    if (!this.quorum?.isVoter || this.stopped) return { errorCode: ErrorCode.NOT_CONTROLLER, ...empty };
    try {
      return { errorCode: ErrorCode.NONE, ...(await call()) };
    } catch (err) {
      this.logger.debug({ err }, 'controller quorum request failed');
      return { errorCode: ErrorCode.NOT_CONTROLLER, ...empty };
    }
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
      metrics: this.metrics,
      createTopics: (req) => this.routeToController((c) => c.createTopics(req.topics as CreateTopicSpec[])),
      deleteTopics: (req) => this.routeToController((c) => c.deleteTopics(req.topics)),
      leaderAndIsr: (req) => this.applyLeaderAndIsr(req),
      updateMetadata: (req) => this.applyUpdateMetadata(req),
      alterPartition: (req) =>
        this.controller.isActive
          ? this.controller.alterPartition(req)
          : Promise.resolve({
              errorCode: ErrorCode.NOT_CONTROLLER,
              errorMessage: null,
              leader: -1,
              leaderEpoch: -1,
              isr: [],
              partitionEpoch: -1,
            }),
      offsetsForLeaderEpoch: (req) => this.replicas.offsetsForLeaderEpoch(req),
      initProducerId: () =>
        this.controller.isActive
          ? this.controller.initProducerId()
          : Promise.resolve({ errorCode: ErrorCode.NOT_CONTROLLER, producerId: -1, producerEpoch: -1 }),
      // The active controller coordinates every group; any broker can say which one that is.
      findCoordinator: () => {
        const coordinator = this.metadata.brokers().find((b) => b.brokerId === this.metadata.controllerId);
        return coordinator
          ? { errorCode: ErrorCode.NONE, coordinator }
          : { errorCode: ErrorCode.NOT_COORDINATOR, coordinator: null };
      },
      joinGroup: (req) =>
        this.controller.coordinator?.joinGroup(req) ??
        Promise.resolve({
          errorCode: ErrorCode.NOT_COORDINATOR,
          generation: -1,
          memberId: '',
          members: [],
          assignment: [],
        }),
      heartbeat: (req) =>
        this.controller.coordinator?.heartbeat(req) ?? { errorCode: ErrorCode.NOT_COORDINATOR },
      leaveGroup: (req) =>
        this.controller.coordinator?.leaveGroup(req) ?? { errorCode: ErrorCode.NOT_COORDINATOR },
      offsetCommit: (req) =>
        this.controller.coordinator?.commitOffsets(req) ??
        Promise.resolve({ errorCode: ErrorCode.NOT_COORDINATOR, results: [] }),
      offsetFetch: (req) =>
        this.controller.coordinator?.fetchOffsets(req) ??
        Promise.resolve({ errorCode: ErrorCode.NOT_COORDINATOR, offsets: [] }),
      describeGroups: (req) =>
        this.controller.coordinator?.describeGroups(req.groupIds) ??
        Promise.resolve({ errorCode: ErrorCode.NOT_COORDINATOR, groups: [] }),
      raftVote: (req) =>
        this.quorumCall(() => this.quorum!.requestVote(req), { term: 0, voteGranted: false }),
      raftAppend: (req) =>
        this.quorumCall(() => this.quorum!.appendEntries(req), { term: 0, success: false, matchIndex: 0 }),
      raftInstallSnapshot: (req) =>
        this.quorumCall(() => this.quorum!.installSnapshot(req), { term: 0, matchIndex: 0 }),
      brokerHeartbeat: (req) =>
        this.quorum?.recordHeartbeat(req) ?? { errorCode: ErrorCode.NOT_CONTROLLER, controllerId: -1 },
    };
    const requestHandler = createRequestHandler(runtime);
    const handler: RequestHandler = async (request, connection) => {
      const finish = this.metrics.startRequest(request.apiKey);
      try {
        return await requestHandler(request, connection);
      } finally {
        finish();
      }
    };
    const server = createServer((socket: Socket) => {
      if (this.stopped) {
        socket.destroy();
        return;
      }
      const conn = new ClientConnection(socket, handler, {
        maxFrameBytes: this.config.socketRequestMaxBytes,
        maxInflight: this.config.maxInflightRequestsPerConnection,
        logger: this.logger,
        onRequestBytes: (bytes) => this.metrics.recordBytesIn(bytes),
        onResponseBytes: (bytes) => this.metrics.recordBytesOut(bytes),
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
    this.replicas.stopIsrChecks();
    await this.fetchers.stopAll();
    await this.metrics.close();
    this.replicas.fetchPurgatory.completeAll();
    this.replicas.producePurgatory.completeAll();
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
    this.quorum?.stop();
    await this.closeNetwork();
    await this.logs.close();
    await this.redisClient?.quit().catch(() => undefined);
    await this.pool?.end();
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
    this.quorum?.stop();
    await this.heartbeat.stop(false);
    await this.closeNetwork();
    await this.logs.close({ clean: false });
    this.redisClient?.disconnect();
    await this.pool?.end();
    this.logger.warn('broker crashed (simulated)');
  }
}
