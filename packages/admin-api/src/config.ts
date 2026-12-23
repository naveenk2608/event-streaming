import { z } from 'zod';
import { envBoolean, envInt } from '@tributary/common';
import { DEFAULT_PG_URL, DEFAULT_REDIS_URL } from '@tributary/controller';

/** Admin API settings, loaded from TRIB_* environment variables. */
export const adminApiConfigSchema = z.object({
  /** Any broker; the admin client discovers the rest through Metadata. */
  bootstrap: z.string().default('127.0.0.1:9091'),
  adminHost: z.string().default('0.0.0.0'),
  adminPort: envInt.min(0).max(65535).default(8080),
  /** How often the event stream refreshes without a cluster event, for high watermarks and lag. */
  adminPollIntervalMs: envInt.positive().default(2_000),
  pgUrl: z.string().default(DEFAULT_PG_URL),
  redisUrl: z.string().default(DEFAULT_REDIS_URL),
  redisPrefix: z.string().default('trib'),
  /** Read topic config from PostgreSQL and subscribe to cluster events in Redis. */
  adminUseStores: envBoolean.default(true),
});

export type AdminApiConfig = z.output<typeof adminApiConfigSchema>;
