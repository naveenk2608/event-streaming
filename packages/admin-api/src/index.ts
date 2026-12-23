import { createLogger, type Logger } from '@tributary/common';
import { AdminClient, type ClusterClientOptions } from '@tributary/client';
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
  const streams = new Map<() => void, () => void>();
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

  app.get('/events', (request, reply) => {
    reply.hijack();
    const res = reply.raw;
    res.writeHead(200, {
      'content-type': 'text/event-stream',
      'cache-control': 'no-cache',
      connection: 'keep-alive',
    });
    let sending = false;
    let again = false;
    const send = async (): Promise<void> => {
      if (sending) {
        again = true;
        return;
      }
      sending = true;
      try {
        const [cluster, topics, groups] = await Promise.all([view.summary(), view.topics(), view.groups()]);
        if (!res.destroyed) {
          res.write(
            `event: snapshot\ndata: ${JSON.stringify({ at: Date.now(), cluster, topics, groups })}\n\n`,
          );
        }
      } catch (err) {
        logger.warn({ err }, 'failed to collect admin API snapshot');
        if (!res.destroyed) res.write(`event: unavailable\ndata: ${JSON.stringify({ at: Date.now() })}\n\n`);
      } finally {
        sending = false;
        if (again && !res.destroyed) {
          again = false;
          void send();
        }
      }
    };
    const refresh = () => void send();
    const timer = setInterval(refresh, options.pollIntervalMs ?? 2_000);
    const stop = () => {
      clearInterval(timer);
      streams.delete(refresh);
      if (!res.destroyed) res.end();
    };
    streams.set(refresh, stop);
    request.raw.on('close', stop);
    void send();
  });

  const unsubscribe = await options.events?.subscribe(() => {
    for (const refresh of streams.keys()) refresh();
  });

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
      await admin.close();
    },
  };
}
