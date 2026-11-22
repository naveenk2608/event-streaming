import pg from 'pg';
import { createLogger, loadConfig } from '@tributary/common';
import { coordinationConfigSchema } from '../config.js';
import { runMigrations } from '../migrate.js';

/** `npm run migrate`: brings the database at TRIB_PG_URL up to the latest schema. */
async function main(): Promise<void> {
  const logger = createLogger({ name: 'migrate' });
  const config = loadConfig(coordinationConfigSchema);
  const pool = new pg.Pool({ connectionString: config.pgUrl, max: 1 });
  try {
    const { applied } = await runMigrations(pool, { logger });
    logger.info(
      { applied: applied.length },
      applied.length ? 'schema migrated' : 'schema already up to date',
    );
  } finally {
    await pool.end();
  }
}

main().catch((err: unknown) => {
  createLogger({ name: 'migrate' }).fatal({ err }, 'migration failed');
  process.exitCode = 1;
});
