import type { Logger } from '@tributary/common';
import type { Redis } from 'ioredis';
import type { ClusterEvents } from './index.js';

/** Cluster events from the controller's Redis channel (PLAN.md, "Redis keys": trib:events). */
export function redisClusterEvents(redis: Redis, channel: string, logger: Logger): ClusterEvents {
  return {
    async subscribe(listener) {
      // A subscribed ioredis connection can do nothing else, so it gets its own connection.
      const subscriber = redis.duplicate();
      subscriber.on('error', (err: unknown) => logger.warn({ err }, 'cluster events connection error'));
      subscriber.on('message', (received: string) => {
        if (received === channel) listener();
      });
      await subscriber.subscribe(channel);
      return async () => {
        await subscriber.quit().catch(() => subscriber.disconnect());
      };
    },
  };
}
