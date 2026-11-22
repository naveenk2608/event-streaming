import { readdir, readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import type pg from 'pg';
import type { Logger } from '@tributary/common';

/** One plain SQL migration file, named `NNNN_snake_name.sql`. */
export interface Migration {
  version: number;
  name: string;
  sql: string;
}

/** `packages/controller/migrations`, from both `src/` (tests, tsx) and `dist/` (built code). */
export const defaultMigrationsDir = fileURLToPath(new URL('../migrations/', import.meta.url));

const FILE_PATTERN = /^(\d{4})_([a-z0-9_]+)\.sql$/;

/** Reads and validates the migration files in `dir`, sorted by version. */
export async function loadMigrations(dir: string = defaultMigrationsDir): Promise<Migration[]> {
  const files = (await readdir(dir)).filter((f) => f.endsWith('.sql'));
  const migrations: Migration[] = [];
  const seen = new Map<number, string>();
  for (const file of files) {
    const match = FILE_PATTERN.exec(file);
    if (!match) {
      throw new Error(`Migration file ${file} must be named NNNN_snake_case_name.sql`);
    }
    const version = Number(match[1]);
    const previous = seen.get(version);
    if (previous) {
      throw new Error(`Duplicate migration version ${version}: ${previous} and ${file}`);
    }
    seen.set(version, file);
    migrations.push({ version, name: match[2] as string, sql: await readFile(join(dir, file), 'utf8') });
  }
  return migrations.sort((a, b) => a.version - b.version);
}

/** Any constant works; it only has to be the same for every process running migrations. */
const MIGRATION_LOCK_KEY = 0x7472_6962; // "trib"

export interface RunMigrationsOptions {
  dir?: string;
  logger?: Logger;
}

export interface RunMigrationsResult {
  /** Migrations applied by this call, as `NNNN_name`. */
  applied: string[];
}

const label = (m: Migration): string => `${String(m.version).padStart(4, '0')}_${m.name}`;

/**
 * Applies every migration not yet recorded in `schema_migrations`, each in its own transaction.
 * A session advisory lock serialises concurrent runners, so several brokers can start at once.
 */
export async function runMigrations(
  pool: pg.Pool,
  options: RunMigrationsOptions = {},
): Promise<RunMigrationsResult> {
  const migrations = await loadMigrations(options.dir);
  const client = await pool.connect();
  const applied: string[] = [];
  try {
    await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_KEY]);
    try {
      await client.query(`
        CREATE TABLE IF NOT EXISTS schema_migrations (
          version    int         PRIMARY KEY,
          name       text        NOT NULL,
          applied_at timestamptz NOT NULL DEFAULT now()
        )`);
      const done = await client.query<{ version: number }>('SELECT version FROM schema_migrations');
      const doneVersions = new Set(done.rows.map((r) => r.version));
      for (const migration of migrations) {
        if (doneVersions.has(migration.version)) continue;
        await client.query('BEGIN');
        try {
          await client.query(migration.sql);
          await client.query('INSERT INTO schema_migrations (version, name) VALUES ($1, $2)', [
            migration.version,
            migration.name,
          ]);
          await client.query('COMMIT');
        } catch (err) {
          await client.query('ROLLBACK');
          throw new Error(`Migration ${label(migration)} failed: ${(err as Error).message}`, { cause: err });
        }
        applied.push(label(migration));
        options.logger?.info({ migration: label(migration) }, 'applied migration');
      }
    } finally {
      await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_KEY]);
    }
  } finally {
    client.release();
  }
  return { applied };
}
