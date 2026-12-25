import { createLogger, type Logger } from '@tributary/common';
import { AdminClient, Producer, type ClusterClientOptions } from '@tributary/client';
import { ErrorCode, ProtocolError } from '@tributary/protocol';
import { Gauge, Registry } from '@prometheus-io/client';
import Fastify, { type FastifyInstance, type FastifyReply } from 'fastify';
import { z } from 'zod';
import { ClusterView, type TopicConfigSource } from './view.js';

export { ClusterView, decodeBytes, type TopicConfigSource } from './view.js';
export { adminApiConfigSchema, type AdminApiConfig } from './config.js';
export { redisClusterEvents } from './events.js';
export type {
  BrokersView,
  ClusterSummary,
  DecodedBytes,
  MessageView,
  PartitionView,
  TopicView,
} from './view.js';

export const packageName = '@tributary/admin-api';

/** Cluster change notifications; the controller publishes them on the `trib:events` Redis channel. */
export interface ClusterEvents {
  /** Calls `listener` on every event; resolves with an unsubscribe function. */
  subscribe(listener: () => void): Promise<() => Promise<void>>;
}

export interface AdminApiOptions {
  bootstrap: ClusterClientOptions['bootstrap'];
  host?: string;
  port?: number;
  /** How often the event stream sends a fresh snapshot even without cluster events (HW and lag move). */
  pollIntervalMs?: number;
  logger?: Logger;
  admin?: AdminClient;
  /** Topic config and replication factor from PostgreSQL. Without it, config is reported as {}. */
  configSource?: TopicConfigSource;
  events?: ClusterEvents;
}

export interface AdminApi {
  app: FastifyInstance;
  view: ClusterView;
  close: () => Promise<void>;
}

const topicName = z.string().regex(/^[a-zA-Z0-9._-]{1,200}$/, 'topic names use letters, digits, . _ -');

const createTopicBody = z.object({
  name: topicName,
  partitions: z.number().int().min(1),
  replicationFactor: z.number().int().min(1).optional(),
  config: z.record(z.string(), z.union([z.string(), z.number(), z.boolean()])).default({}),
});

const produceBody = z.object({
  key: z.string().max(10_000).nullable().default(null),
  value: z.string().max(1_000_000).nullable(),
  /** Omitted: the producer's partitioner picks one (by key, or sticky for keyless records). */
  partition: z.number().int().min(0).optional(),
  headers: z.record(z.string(), z.string()).default({}),
});

const messagesQuery = z.object({
  partition: z.coerce.number().int().min(0),
  offset: z.coerce.number().int().min(0).default(0),
  limit: z.coerce.number().int().min(1).max(500).default(50),
});

/** HTTP status for a broker error code, so clients see 404/409/503 rather than a blanket 500. */
function statusFor(code: ErrorCode): number {
  switch (code) {
    case ErrorCode.UNKNOWN_TOPIC_OR_PARTITION:
      return 404;
    case ErrorCode.TOPIC_ALREADY_EXISTS:
      return 409;
    case ErrorCode.INVALID_REQUEST:
    case ErrorCode.OFFSET_OUT_OF_RANGE:
      return 400;
    default:
      return 503;
  }
}

function sendError(reply: FastifyReply, err: unknown): FastifyReply {
  if (err instanceof ProtocolError) {
    return reply.code(statusFor(err.code)).send({ error: err.message, errorCode: err.code });
  }
  if (err instanceof z.ZodError) {
    return reply.code(400).send({ error: err.issues.map((i) => `${i.path.join('.')}: ${i.message}`) });
  }
  return reply.code(503).send({ error: (err as Error).message });
}

/** Fastify HTTP + server-sent events service for the dashboard (docs/PLAN.md, "Admin API"). */
export async function startAdminApi(options: AdminApiOptions): Promise<AdminApi> {
  const logger = options.logger ?? createLogger({ name: 'admin-api' });
  const app = Fastify({ logger: false });
  const admin = options.admin ?? new AdminClient({ bootstrap: options.bootstrap });
  const view = new ClusterView(admin, options.configSource);
  const streams = new Map<(frame: string) => void, () => void>();
  let closed = false;

  // Consumer lag, computed on every scrape (PLAN.md, "Metrics": exported by the admin API).
  const registry = new Registry();
  new Gauge({
    name: 'trib_consumer_group_lag',
    help: 'High watermark minus the committed offset, per group and partition.',
    labelNames: ['group', 'topic', 'partition'],
    registers: [registry],
    async collect() {
      this.reset();
      const groups = await view.groups().catch(() => []);
      for (const g of groups) {
        const lags = await view.groupLag(g.groupId).catch(() => []);
        for (const l of lags) {
          this.set({ group: g.groupId, topic: l.topic, partition: String(l.partition) }, l.lag);
        }
      }
    },
  });

  app.get('/health', async () => ({ ok: true }));

  app.get('/metrics', async (_request, reply) => {
    const body = await registry.metrics();
    return reply.header('content-type', registry.contentType).send(body);
  });

  app.get('/brokers', async (_request, reply) => {
    try {
      return await view.brokers();
    } catch (err) {
      return sendError(reply, err);
    }
  });

  app.get('/topics', async (_request, reply) => {
    try {
      return await view.topics();
    } catch (err) {
      return sendError(reply, err);
    }
  });

  app.post('/topics', async (request, reply) => {
    try {
      const body = createTopicBody.parse(request.body);
      await admin.createTopic(body);
      refresh();
      return await reply.code(201).send({ name: body.name });
    } catch (err) {
      return sendError(reply, err);
    }
  });

  app.delete('/topics/:name', async (request, reply) => {
    try {
      const { name } = request.params as { name: string };
      const [result] = await admin.deleteTopics([name]);
      const code = (result?.errorCode ?? ErrorCode.UNKNOWN_TOPIC_OR_PARTITION) as ErrorCode;
      if (code !== ErrorCode.NONE) throw new ProtocolError(code, result?.errorMessage ?? name);
      refresh();
      return await reply.code(204).send();
    } catch (err) {
      return sendError(reply, err);
    }
  });

  app.get('/topics/:name/partitions', async (request, reply) => {
    try {
      const { name } = request.params as { name: string };
      const partitions = await view.partitions(name);
      if (!partitions) return await reply.code(404).send({ error: `unknown topic ${name}` });
      return partitions;
    } catch (err) {
      return sendError(reply, err);
    }
  });

  app.get('/topics/:name/messages', async (request, reply) => {
    try {
      const { name } = request.params as { name: string };
      const query = messagesQuery.parse(request.query);
      const topic = await view.topic(name);
      if (!topic) return await reply.code(404).send({ error: `unknown topic ${name}` });
      if (!topic.partitions.some((p) => p.partition === query.partition)) {
        return await reply.code(404).send({ error: `unknown partition ${name}-${query.partition}` });
      }
      return await view.messages(name, query.partition, query.offset, query.limit);
    } catch (err) {
      return sendError(reply, err);
    }
  });

  // Produces one record with acks=all, for trying a topic out from the dashboard.
  let producer: Producer | undefined;
  app.post('/topics/:name/messages', async (request, reply) => {
    try {
      const { name } = request.params as { name: string };
      const body = produceBody.parse(request.body);
      if (!(await view.topic(name))) return await reply.code(404).send({ error: `unknown topic ${name}` });
      producer ??= new Producer(admin.cluster, { acks: 'all', deliveryTimeoutMs: 10_000 });
      const meta = await producer.send({
        topic: name,
        key: body.key,
        value: body.value,
        partition: body.partition,
        headers: body.headers,
      });
      refresh();
      return await reply.code(201).send(meta);
    } catch (err) {
      return sendError(reply, err);
    }
  });

  app.get('/groups', async (_request, reply) => {
    try {
      return await view.groups();
    } catch (err) {
      return sendError(reply, err);
    }
  });

  app.get('/groups/:id/lag', async (request, reply) => {
    try {
      const { id } = request.params as { id: string };
      return await view.groupLag(id);
    } catch (err) {
      return sendError(reply, err);
    }
  });

  // One snapshot loop serves every open event stream: each tick reads the cluster once and sends the same
  // snapshot to all of them, and the loop runs only while someone is listening.
  const listeners = new Set<(frame: string) => void>();
  let lastFrame: { at: number; frame: string } | undefined;
  let collecting = false;
  let again = false;
  let timer: NodeJS.Timeout | undefined;
  const pollIntervalMs = options.pollIntervalMs ?? 2_000;
  const broadcast = async (): Promise<void> => {
    if (collecting) {
      again = true;
      return;
    }
    collecting = true;
    let frame: string;
    try {
      const at = Date.now();
      frame = `event: snapshot\ndata: ${JSON.stringify({ at, ...(await view.snapshot()) })}\n\n`;
      lastFrame = { at, frame };
    } catch (err) {
      logger.warn({ err }, 'failed to collect admin API snapshot');
      frame = `event: unavailable\ndata: ${JSON.stringify({ at: Date.now() })}\n\n`;
      lastFrame = undefined;
    } finally {
      collecting = false;
    }
    for (const listener of listeners) listener(frame);
    if (again) {
      again = false;
      void broadcast();
    }
  };
  const refresh = (): void => {
    if (listeners.size > 0) void broadcast();
  };

  app.get('/events', (request, reply) => {
    reply.hijack();
    const res = reply.raw;
    res.writeHead(200, {
      'content-type': 'text/event-stream',
      'cache-control': 'no-cache',
      connection: 'keep-alive',
      'x-accel-buffering': 'no',
    });
    const listener = (frame: string): void => {
      if (!res.destroyed) res.write(frame);
    };
    listeners.add(listener);
    if (!timer) {
      timer = setInterval(refresh, pollIntervalMs);
      timer.unref();
    }
    const stop = (): void => {
      streams.delete(listener);
      if (!listeners.delete(listener)) return;
      if (listeners.size === 0 && timer) {
        clearInterval(timer);
        timer = undefined;
      }
      if (!res.destroyed) res.end();
    };
    streams.set(listener, stop);
    request.raw.on('close', stop);
    // A new stream gets the latest snapshot at once when it is fresh, and otherwise asks for one.
    if (lastFrame && Date.now() - lastFrame.at < pollIntervalMs) listener(lastFrame.frame);
    else void broadcast();
  });

  const unsubscribe = await options.events?.subscribe(refresh);

  await app.listen({ host: options.host ?? '0.0.0.0', port: options.port ?? 8080 });

  return {
    app,
    view,
    close: async () => {
      if (closed) return;
      closed = true;
      await unsubscribe?.();
      for (const stop of [...streams.values()]) stop();
      await app.close();
      await producer?.close().catch(() => undefined);
      await admin.close();
    },
  };
}
