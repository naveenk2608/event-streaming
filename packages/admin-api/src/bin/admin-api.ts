import { createLogger, loadConfig } from '@tributary/common';
import { MetadataStore, redisKeys } from '@tributary/controller';
import { Redis } from 'ioredis';
import pg from 'pg';
import { adminApiConfigSchema } from '../config.js';
import { redisClusterEvents } from '../events.js';
import { startAdminApi } from '../index.js';

/** Starts the admin API from TRIB_* environment variables and stops it cleanly on SIGINT or SIGTERM. */
async function main(): Promise<void> {
  const config = loadConfig(adminApiConfigSchema);
  const logger = createLogger({ name: 'admin-api' });
  const pool = config.adminUseStores ? new pg.Pool({ connectionString: config.pgUrl, max: 2 }) : undefined;
  const redis = config.adminUseStores
    ? new Redis(config.redisUrl, { maxRetriesPerRequest: 2, lazyConnect: true })
    : undefined;
  await redis?.connect();
  const api = await startAdminApi({
    bootstrap: config.bootstrap,
    host: config.adminHost,
    port: config.adminPort,
    pollIntervalMs: config.adminPollIntervalMs,
    logger,
    configSource: pool ? new MetadataStore(pool) : undefined,
    events: redis ? redisClusterEvents(redis, redisKeys(config.redisPrefix).events, logger) : undefined,
  });
  logger.info({ port: config.adminPort }, 'admin API listening');

  let stopping = false;
  const stop = (signal: string): void => {
    if (stopping) return;
    stopping = true;
    logger.info({ signal }, 'shutting down');
    void (async () => {
      await api.close();
      await redis?.quit().catch(() => undefined);
      await pool?.end();
    })().then(
      () => process.exit(0),
      (err: unknown) => {
        logger.fatal({ err }, 'shutdown failed');
        process.exit(1);
      },
    );
  };
  process.on('SIGINT', () => stop('SIGINT'));
  process.on('SIGTERM', () => stop('SIGTERM'));
}

main().catch((err: unknown) => {
  createLogger({ name: 'admin-api' }).fatal({ err }, 'admin API failed to start');
  process.exitCode = 1;
});
