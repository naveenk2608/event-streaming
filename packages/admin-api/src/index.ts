import { createLogger, type Logger } from '@tributary/common';
import { AdminClient, type ClusterClientOptions } from '@tributary/client';
import Fastify, { type FastifyInstance } from 'fastify';

export const packageName = '@tributary/admin-api';

export interface AdminApiOptions {
  bootstrap: ClusterClientOptions['bootstrap'];
  host?: string;
  port?: number;
  pollIntervalMs?: number;
  logger?: Logger;
  admin?: AdminClient;
}

export interface AdminApi {
  app: FastifyInstance;
  close: () => Promise<void>;
}

/** HTTP and SSE service used by the dashboard. */
export async function startAdminApi(options: AdminApiOptions): Promise<AdminApi> {
  const logger = options.logger ?? createLogger({ name: 'admin-api' });
  const app = Fastify({ logger: false });
  const admin = options.admin ?? new AdminClient({ bootstrap: options.bootstrap });
  let closed = false;

  app.get('/health', async () => ({ ok: true }));

  app.get('/api/cluster', async () => {
    const cluster = await admin.describeCluster();
    const topics = await admin.describeTopics();
    const underReplicated = topics.reduce(
      (count, topic) =>
        count +
        topic.partitions.reduce(
          (partitions, partition) =>
            partitions + (partition.leader >= 0 && partition.isr.length < partition.replicas.length ? 1 : 0),
          0,
        ),
      0,
    );
    const offline = topics.reduce(
      (count, topic) =>
        count +
        topic.partitions.reduce((partitions, partition) => partitions + (partition.leader < 0 ? 1 : 0), 0),
      0,
    );
    return { ...cluster, underReplicated, offline };
  });

  app.get('/api/topics', async () => admin.describeTopics());

  app.get('/api/topics/:topic', async (request) => {
    const { topic } = request.params as { topic: string };
    return admin.describeTopics([topic]);
  });

  app.get('/api/events', async (request, reply) => {
    reply.raw.setHeader('content-type', 'text/event-stream');
    reply.raw.setHeader('cache-control', 'no-cache');
    reply.raw.setHeader('connection', 'keep-alive');

    const send = async () => {
      try {
        const cluster = await admin.describeCluster();
        const topics = await admin.describeTopics();
        const underReplicated = topics.reduce(
          (count, item) =>
            count +
            item.partitions.filter(
              (partition) => partition.leader >= 0 && partition.isr.length < partition.replicas.length,
            ).length,
          0,
        );
        reply.raw.write(`event: snapshot\ndata: ${JSON.stringify({ cluster, topics, underReplicated })}\n\n`);
      } catch (err) {
        logger.error({ err }, 'failed to collect admin API snapshot');
      }
    };

    await send();
    const timer = setInterval(() => void send(), options.pollIntervalMs ?? 2_000);
    request.raw.on('close', () => clearInterval(timer));
    return reply;
  });

  await app.listen({ host: options.host ?? '0.0.0.0', port: options.port ?? 8080 });

  return {
    app,
    close: async () => {
      if (closed) return;
      closed = true;
      await app.close();
      await admin.close();
    },
  };
}
