import { createServer, type Server, type Socket } from 'node:net';
import type { AddressInfo } from 'node:net';
import { createLogger, type Logger } from '@tributary/common';
import { ErrorCode, type CreateTopicsResponse, type TopicResult } from '@tributary/protocol';
import { LogManager } from '@tributary/storage';
import { brokerConfigSchema, type BrokerConfig, type BrokerConfigInput } from './config.js';
import { ClientConnection } from './connection.js';
import { createRequestHandler, type BrokerRuntime } from './handlers.js';
import { LocalMetadataStore, type StoredTopic } from './metadata/local-metadata-store.js';
import { MetadataCache, type CachedTopic } from './metadata/metadata-cache.js';
import { Partition } from './partition.js';
import { ReplicaManager } from './replica-manager.js';
import { parseTopicConfig, toLogConfig } from './topic-config.js';

export interface BrokerStartOptions {
  logger?: Logger;
}

/**
 * A single broker (Phase 2): partition logs, local topic metadata and the TCP server for Produce, Fetch,
 * ListOffsets, Metadata, CreateTopics and DeleteTopics.
 */
export class Broker {
  private readonly connections = new Set<ClientConnection>();
  private server: Server | undefined;
  private stopped = false;
  readonly metadata = new MetadataCache();
  readonly replicas: ReplicaManager;

  private constructor(
    readonly config: BrokerConfig,
    readonly logger: Logger,
    readonly logs: LogManager,
    private readonly store: LocalMetadataStore,
  ) {
    this.replicas = new ReplicaManager(config.brokerId, this.metadata, logger);
  }

  static async start(input: BrokerConfigInput = {}, options: BrokerStartOptions = {}): Promise<Broker> {
    const config = brokerConfigSchema.parse(input);
    const logger =
      options.logger ?? createLogger({ name: 'broker', bindings: { brokerId: config.brokerId } });
    const logs = await LogManager.open(config.dataDir, { config: config.log, logger });
    const store = await LocalMetadataStore.open(config.dataDir);
    const broker = new Broker(config, logger, logs, store);
    for (const topic of store.topics()) await broker.openTopic(topic);
    await broker.listen();
    broker.refreshMetadata();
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

  private async openTopic(topic: StoredTopic): Promise<void> {
    const logConfig = toLogConfig(topic.config);
    for (let p = 0; p < topic.partitionCount; p++) {
      const log = await this.logs.getOrCreate(topic.name, p, logConfig);
      const partition = new Partition(
        topic.name,
        p,
        log,
        this.brokerId,
        { leader: this.brokerId, leaderEpoch: 0, replicas: [this.brokerId], isr: [this.brokerId] },
        this.replicas.hooks,
      );
      this.replicas.add(partition);
    }
  }

  private refreshMetadata(): void {
    const topics: CachedTopic[] = this.store.topics().map((t) => ({
      name: t.name,
      topicId: t.topicId,
      replicationFactor: t.replicationFactor,
      config: t.config,
      partitions: Array.from({ length: t.partitionCount }, (_, p) => {
        const partition = this.replicas.get(t.name, p);
        return {
          partition: p,
          errorCode: ErrorCode.NONE,
          leader: this.brokerId,
          leaderEpoch: partition?.leaderEpoch ?? 0,
          replicas: [this.brokerId],
          isr: [this.brokerId],
        };
      }),
    }));
    this.metadata.update({
      controllerId: this.brokerId,
      controllerEpoch: 0,
      brokers: [{ brokerId: this.brokerId, host: this.advertisedHost, port: this.port }],
      topics,
    });
  }

  private async createTopics(req: {
    topics: {
      name: string;
      partitions: number;
      replicationFactor?: number;
      config: Record<string, unknown>;
    }[];
  }): Promise<CreateTopicsResponse> {
    const results: TopicResult[] = [];
    const liveBrokers = 1;
    for (const t of req.topics) {
      const replicationFactor = t.replicationFactor ?? this.config.defaultReplicationFactor;
      if (this.store.get(t.name)) {
        results.push({ name: t.name, errorCode: ErrorCode.TOPIC_ALREADY_EXISTS, errorMessage: null });
        continue;
      }
      if (replicationFactor > liveBrokers) {
        results.push({
          name: t.name,
          errorCode: ErrorCode.INVALID_REQUEST,
          errorMessage: `Replication factor ${replicationFactor} is larger than the ${liveBrokers} live broker(s)`,
        });
        continue;
      }
      let config;
      try {
        config = parseTopicConfig(t.config);
      } catch (err) {
        results.push({
          name: t.name,
          errorCode: ErrorCode.INVALID_REQUEST,
          errorMessage: (err as Error).message,
        });
        continue;
      }
      const stored = await this.store.create({
        name: t.name,
        partitionCount: t.partitions,
        replicationFactor,
        config,
      });
      await this.openTopic(stored);
      results.push({ name: t.name, errorCode: ErrorCode.NONE, errorMessage: null });
      this.logger.info({ topic: t.name, partitions: t.partitions, replicationFactor }, 'created topic');
    }
    this.refreshMetadata();
    return { errorCode: ErrorCode.NONE, topics: results };
  }

  private async deleteTopics(req: { topics: string[] }): Promise<CreateTopicsResponse> {
    const results: TopicResult[] = [];
    for (const name of req.topics) {
      const topic = this.store.get(name);
      if (!topic) {
        results.push({ name, errorCode: ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, errorMessage: null });
        continue;
      }
      await this.store.delete(name);
      for (let p = 0; p < topic.partitionCount; p++) {
        this.replicas.remove(name, p);
        await this.logs.delete(name, p);
      }
      results.push({ name, errorCode: ErrorCode.NONE, errorMessage: null });
      this.logger.info({ topic: name }, 'deleted topic');
    }
    this.refreshMetadata();
    return { errorCode: ErrorCode.NONE, topics: results };
  }

  private async listen(): Promise<void> {
    const runtime: BrokerRuntime = {
      brokerId: this.brokerId,
      logger: this.logger,
      metadata: this.metadata,
      replicas: this.replicas,
      createTopics: (req) => this.createTopics(req),
      deleteTopics: (req) => this.deleteTopics(req),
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

  /** Stops accepting connections, answers parked requests, closes connections and logs. */
  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    const server = this.server;
    const closed = server ? new Promise<void>((resolve) => server.close(() => resolve())) : Promise.resolve();
    this.replicas.fetchPurgatory.completeAll();
    for (const conn of this.connections) conn.close();
    await closed;
    await this.logs.close();
    this.logger.info('broker stopped');
  }
}
