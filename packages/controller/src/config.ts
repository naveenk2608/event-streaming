import { z } from 'zod';

export const DEFAULT_PG_URL = 'postgres://tributary:tributary@localhost:5432/tributary';
export const DEFAULT_REDIS_URL = 'redis://localhost:6379';

/** Connection settings shared by everything that talks to PostgreSQL and Redis. */
export const coordinationConfigSchema = z.object({
  pgUrl: z.string().default(DEFAULT_PG_URL),
  redisUrl: z.string().default(DEFAULT_REDIS_URL),
});

export type CoordinationConfig = z.output<typeof coordinationConfigSchema>;
