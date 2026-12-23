import { createServer, type Server } from 'node:http';
import { monitorEventLoopDelay } from 'node:perf_hooks';
import { Counter, Gauge, Histogram, Registry } from '@prometheus-io/client';
import { apiKeyName, isApiKey } from '@tributary/protocol';
import { createLogger, type Logger } from '@tributary/common';

/** Sampling interval of the event-loop delay histogram; every sample includes it, so it is subtracted. */
const EVENT_LOOP_RESOLUTION_MS = 10;

export interface BrokerMetricsState {
  underReplicatedPartitions: number;
  offlinePartitions: number;
  fetchPurgatorySize: number;
  producePurgatorySize: number;
}

export class BrokerMetrics {
  readonly registry = new Registry();
  private readonly eventLoopDelay = monitorEventLoopDelay({ resolution: EVENT_LOOP_RESOLUTION_MS });
  private httpServer: Server | undefined;
  private readonly produceRequests: Counter<'acks'>;
  private readonly fetchRequests: Counter<'kind'>;
  private readonly bytesIn: Counter;
  private readonly bytesOut: Counter;
  private readonly topicBytesIn: Counter<'topic'>;
  private readonly topicBytesOut: Counter<'topic' | 'kind'>;
  private readonly requestDuration: Histogram<'api'>;
  private readonly underReplicatedPartitions: Gauge;
  private readonly offlinePartitions: Gauge;
  private readonly isrShrinks: Counter;
  private readonly isrExpands: Counter;
  private readonly purgatorySize: Gauge<'op'>;
  private readonly eventLoopLag: Gauge;

  constructor(
    private readonly stateProvider: () => BrokerMetricsState,
    private readonly logger: Logger = createLogger({ name: 'broker-metrics' }),
  ) {
    const state = this.stateProvider;
    const eventLoopDelay = this.eventLoopDelay;
    this.produceRequests = new Counter({
      name: 'trib_produce_requests_total',
      help: 'Produce requests received by durability level.',
      labelNames: ['acks'],
      registers: [this.registry],
    });
    this.fetchRequests = new Counter({
      name: 'trib_fetch_requests_total',
      help: 'Fetch requests received by consumer or replica kind.',
      labelNames: ['kind'],
      registers: [this.registry],
    });
    this.bytesIn = new Counter({
      name: 'trib_bytes_in_total',
      help: 'Bytes received from client and replica connections.',
      registers: [this.registry],
    });
    this.bytesOut = new Counter({
      name: 'trib_bytes_out_total',
      help: 'Bytes sent to client and replica connections.',
      registers: [this.registry],
    });
    this.topicBytesIn = new Counter({
      name: 'trib_topic_bytes_in_total',
      help: 'Record batch bytes appended through Produce, per topic.',
      labelNames: ['topic'],
      registers: [this.registry],
    });
    this.topicBytesOut = new Counter({
      name: 'trib_topic_bytes_out_total',
      help: 'Record batch bytes returned by Fetch, per topic and consumer or replica kind.',
      labelNames: ['topic', 'kind'],
      registers: [this.registry],
    });
    this.requestDuration = new Histogram({
      name: 'trib_request_duration_seconds',
      help: 'Time spent handling requests by API.',
      labelNames: ['api'],
      registers: [this.registry],
    });
    this.underReplicatedPartitions = new Gauge({
      name: 'trib_under_replicated_partitions',
      help: 'Partitions whose in-sync replica count is below their replica count.',
      collect: function () {
        this.set(state().underReplicatedPartitions);
      },
      registers: [this.registry],
    });
    this.offlinePartitions = new Gauge({
      name: 'trib_offline_partitions',
      help: 'Partitions without an elected leader.',
      collect: function () {
        this.set(state().offlinePartitions);
      },
      registers: [this.registry],
    });
    this.isrShrinks = new Counter({
      name: 'trib_isr_shrinks_total',
      help: 'Partition ISR shrink events.',
      registers: [this.registry],
    });
    this.isrExpands = new Counter({
      name: 'trib_isr_expands_total',
      help: 'Partition ISR expansion events.',
      registers: [this.registry],
    });
    this.purgatorySize = new Gauge({
      name: 'trib_purgatory_size',
      help: 'Delayed operations currently waiting in purgatory.',
      labelNames: ['op'],
      collect: function () {
        const snapshot = state();
        this.set({ op: 'fetch' }, snapshot.fetchPurgatorySize);
        this.set({ op: 'produce' }, snapshot.producePurgatorySize);
      },
      registers: [this.registry],
    });
    this.eventLoopLag = new Gauge({
      name: 'trib_event_loop_lag_seconds',
      help: 'Mean event loop delay in seconds since the previous scrape.',
      collect: function () {
        const mean = eventLoopDelay.mean;
        this.set(Number.isFinite(mean) ? Math.max(0, mean / 1e9 - EVENT_LOOP_RESOLUTION_MS / 1e3) : 0);
        // A fresh window per scrape, so a stall shows up now and does not fade into a lifetime average.
        eventLoopDelay.reset();
      },
      registers: [this.registry],
    });
    this.eventLoopDelay.enable();
  }

  get port(): number {
    const address = this.httpServer?.address();
    return address && typeof address === 'object' ? address.port : 0;
  }

  recordProduceRequest(acks: -1 | 0 | 1): void {
    this.produceRequests.inc({ acks: acks === -1 ? 'all' : String(acks) });
  }

  recordFetchRequest(kind: 'consumer' | 'replica'): void {
    this.fetchRequests.inc({ kind });
  }

  recordBytesIn(bytes: number): void {
    this.bytesIn.inc(bytes);
  }

  recordBytesOut(bytes: number): void {
    this.bytesOut.inc(bytes);
  }

  recordTopicBytesIn(topic: string, bytes: number): void {
    if (bytes > 0) this.topicBytesIn.inc({ topic }, bytes);
  }

  recordTopicBytesOut(topic: string, kind: 'consumer' | 'replica', bytes: number): void {
    if (bytes > 0) this.topicBytesOut.inc({ topic, kind }, bytes);
  }

  recordIsrChange(before: readonly number[], after: readonly number[]): void {
    if (after.length < before.length) this.isrShrinks.inc();
    else if (after.length > before.length) this.isrExpands.inc();
  }

  startRequest(apiKey: number): () => number {
    const api = isApiKey(apiKey) ? apiKeyName(apiKey) : 'unknown';
    return this.requestDuration.startTimer({ api });
  }

  async listen(host: string, port: number): Promise<void> {
    if (this.httpServer) throw new Error('Metrics server is already listening');
    const server = createServer((request, response) => {
      if (request.method !== 'GET' || request.url !== '/metrics') {
        response.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
        response.end('not found\n');
        return;
      }
      void this.registry.metrics().then(
        (body) => {
          if (response.destroyed) return;
          response.writeHead(200, {
            'content-type': this.registry.contentType,
            'content-length': Buffer.byteLength(body),
            connection: 'close',
          });
          response.end(body);
        },
        (err: unknown) => {
          this.logger.error({ err }, 'failed to collect broker metrics');
          if (response.destroyed) return;
          response.writeHead(500, { 'content-type': 'text/plain; charset=utf-8' });
          response.end('metrics collection failed\n');
        },
      );
    });
    this.httpServer = server;
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(port, host, () => {
        server.off('error', reject);
        resolve();
      });
    }).catch((err: unknown) => {
      this.httpServer = undefined;
      throw err;
    });
  }

  async close(): Promise<void> {
    this.eventLoopDelay.disable();
    const server = this.httpServer;
    this.httpServer = undefined;
    if (!server) return;
    await new Promise<void>((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
    });
  }
}
