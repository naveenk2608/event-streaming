import { createLogger, delay, type Logger } from '@tributary/common';
import {
  ApiKey,
  decodeJson,
  encodeJson,
  ErrorCode,
  metadataResponseSchema,
  ProtocolError,
  type BrokerInfo,
  type FrameBody,
  type MetadataResponse,
  type PartitionMetadata,
  type TopicMetadata,
} from '@tributary/protocol';
import { BrokerConnection, ConnectionClosedError, type RequestOptions } from './connection.js';

export interface ClusterClientOptions {
  /** `host:port` addresses to bootstrap from; any live broker will do. */
  bootstrap: string[] | string;
  clientId?: string;
  requestTimeoutMs?: number;
  connectTimeoutMs?: number;
  /** Timeout for each Metadata request; a broker that does not answer in time is skipped. Default 5 000 ms. */
  metadataTimeoutMs?: number;
  logger?: Logger;
  /**
   * Rewrites every address before connecting (bootstrap and advertised broker addresses alike), for
   * example to reach brokers through a proxy such as Toxiproxy in tests. Default: unchanged.
   */
  mapAddress?: (host: string, port: number) => { host: string; port: number };
}

export function parseBootstrap(bootstrap: string[] | string): { host: string; port: number }[] {
  const list = Array.isArray(bootstrap) ? bootstrap : bootstrap.split(',');
  return list
    .map((s) => s.trim())
    .filter((s) => s.length > 0)
    .map((s) => {
      const i = s.lastIndexOf(':');
      if (i <= 0) throw new Error(`Bootstrap address "${s}" must be host:port`);
      const port = Number(s.slice(i + 1));
      if (!Number.isInteger(port) || port <= 0 || port > 65535) throw new Error(`Bad port in "${s}"`);
      return { host: s.slice(0, i), port };
    });
}

/**
 * Shared plumbing for producers, consumers and the admin client: cluster metadata, one connection per
 * broker, and routing requests to partition leaders or the controller.
 */
export class ClusterClient {
  readonly clientId: string;
  readonly logger: Logger;
  private readonly bootstrap: { host: string; port: number }[];
  private readonly connections = new Map<string, Promise<BrokerConnection>>();
  private meta: MetadataResponse | undefined;
  private refreshing: Promise<MetadataResponse> | undefined;
  private refreshCursor = 0;
  private readonly metadataTimeoutMs: number;
  private closed = false;

  constructor(readonly options: ClusterClientOptions) {
    this.bootstrap = parseBootstrap(options.bootstrap);
    if (this.bootstrap.length === 0) throw new Error('At least one bootstrap address is required');
    this.clientId = options.clientId ?? 'tributary-client';
    this.metadataTimeoutMs = options.metadataTimeoutMs ?? 5_000;
    this.logger = options.logger ?? createLogger({ name: 'client' });
  }

  private connectTo(host: string, port: number): Promise<BrokerConnection> {
    const key = `${host}:${port}`;
    const existing = this.connections.get(key);
    if (existing) return existing;
    const target = this.options.mapAddress?.(host, port) ?? { host, port };
    const pending = BrokerConnection.connect({
      host: target.host,
      port: target.port,
      clientId: this.clientId,
      requestTimeoutMs: this.options.requestTimeoutMs,
      connectTimeoutMs: this.options.connectTimeoutMs,
    }).then(
      (conn) => {
        conn.onClose(() => {
          if (this.connections.get(key) === pending) this.connections.delete(key);
        });
        return conn;
      },
      (err: unknown) => {
        this.connections.delete(key);
        throw err;
      },
    );
    this.connections.set(key, pending);
    return pending;
  }

  private brokerAddress(brokerId: number): BrokerInfo | undefined {
    return this.meta?.brokers.find((b) => b.brokerId === brokerId);
  }

  /** A connection to a broker by address (shared with every other request to that address). */
  connectionToAddress(host: string, port: number): Promise<BrokerConnection> {
    return this.connectTo(host, port);
  }

  /** A connection to any reachable broker: known brokers first, then the bootstrap list. */
  async anyConnection(): Promise<BrokerConnection> {
    const candidates = [...(this.meta?.brokers ?? []), ...this.bootstrap];
    let lastError: unknown;
    for (const c of candidates) {
      try {
        return await this.connectTo(c.host, c.port);
      } catch (err) {
        lastError = err;
      }
    }
    throw new ConnectionClosedError(
      `any broker (${candidates.map((c) => `${c.host}:${c.port}`).join(', ')})`,
      lastError,
    );
  }

  /** A connection to a specific broker, refreshing metadata once if its address is unknown. */
  async connectionTo(brokerId: number): Promise<BrokerConnection> {
    let info = this.brokerAddress(brokerId);
    if (!info) {
      await this.refreshMetadata();
      info = this.brokerAddress(brokerId);
    }
    if (!info)
      throw new ProtocolError(ErrorCode.NOT_LEADER_OR_FOLLOWER, `broker ${brokerId} is not in the cluster`);
    return this.connectTo(info.host, info.port);
  }

  /** Fetches fresh metadata for every topic; concurrent callers share one request. */
  refreshMetadata(): Promise<MetadataResponse> {
    if (this.refreshing) return this.refreshing;
    this.refreshing = (async () => {
      let lastError: unknown;
      for (let round = 0; round < 3 && !this.closed; round++) {
        // Ask each known broker in turn, so a dead or frozen broker only costs one short timeout.
        const seen = new Set<string>();
        const candidates = [...(this.meta?.brokers ?? []), ...this.bootstrap].filter((c) => {
          const k = `${c.host}:${c.port}`;
          if (seen.has(k)) return false;
          seen.add(k);
          return true;
        });
        const start = this.refreshCursor++ % candidates.length;
        for (let i = 0; i < candidates.length && !this.closed; i++) {
          const c = candidates[(start + i) % candidates.length] as { host: string; port: number };
          let conn: BrokerConnection | undefined;
          try {
            conn = await this.connectTo(c.host, c.port);
            const body = await conn.request(ApiKey.Metadata, encodeJson({ topics: null }), {
              timeoutMs: this.metadataTimeoutMs,
            });
            const meta = decodeJson(metadataResponseSchema, body, 'Metadata response');
            if (meta.errorCode !== ErrorCode.NONE) {
              throw new ProtocolError(meta.errorCode as ErrorCode, 'Metadata');
            }
            this.meta = meta;
            return meta;
          } catch (err) {
            lastError = err;
            if (err instanceof ProtocolError && err.code === ErrorCode.REQUEST_TIMED_OUT) conn?.close();
          }
        }
        await delay(100 * (round + 1));
      }
      throw lastError ?? new ConnectionClosedError('any broker');
    })().finally(() => {
      this.refreshing = undefined;
    });
    return this.refreshing;
  }

  async metadata(): Promise<MetadataResponse> {
    return this.meta ?? this.refreshMetadata();
  }

  /** Topic metadata, refreshing once if the topic is unknown. */
  async topic(name: string): Promise<TopicMetadata> {
    let t = (await this.metadata()).topics.find((x) => x.name === name);
    if (!t || t.errorCode !== ErrorCode.NONE) {
      t = (await this.refreshMetadata()).topics.find((x) => x.name === name);
    }
    if (!t || t.errorCode !== ErrorCode.NONE) {
      throw new ProtocolError(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, `topic ${name}`);
    }
    return t;
  }

  async partition(topic: string, partition: number): Promise<PartitionMetadata> {
    const p = (await this.topic(topic)).partitions.find((x) => x.partition === partition);
    if (!p) throw new ProtocolError(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, `${topic}-${partition}`);
    return p;
  }

  /** Sends a request to a broker and returns the response body. */
  async send(brokerId: number, apiKey: number, body: FrameBody, options?: RequestOptions): Promise<Buffer> {
    const conn = await this.connectionTo(brokerId);
    return conn.request(apiKey, body, options);
  }

  /** Sends a request to the controller. */
  async sendToController(apiKey: number, body: FrameBody, options?: RequestOptions): Promise<Buffer> {
    let controllerId = (await this.metadata()).controllerId;
    if (controllerId < 0) controllerId = (await this.refreshMetadata()).controllerId;
    if (controllerId < 0) throw new ProtocolError(ErrorCode.NOT_CONTROLLER, 'no controller is known');
    return this.send(controllerId, apiKey, body, options);
  }

  async close(): Promise<void> {
    this.closed = true;
    const conns = [...this.connections.values()];
    this.connections.clear();
    for (const p of conns) {
      try {
        (await p).close();
      } catch {
        // never connected
      }
    }
  }
}
