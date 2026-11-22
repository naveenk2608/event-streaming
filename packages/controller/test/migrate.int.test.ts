import pg from 'pg';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { runMigrations } from '@tributary/controller';
import { createTestDatabase, type TestDatabase } from '../../../tests/helpers/pg.js';

describe('runMigrations (PostgreSQL)', () => {
  let db: TestDatabase;
  let pool: pg.Pool;

  beforeEach(async () => {
    db = await createTestDatabase();
    pool = new pg.Pool({ connectionString: db.url, max: 4 });
  });

  afterEach(async () => {
    await pool.end();
    await db.drop();
  });

  it('creates the whole schema from scratch', async () => {
    const result = await runMigrations(pool);
    expect(result.applied).toEqual(['0001_initial_schema']);

    const tables = await pool.query<{ table_name: string }>(
      `SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name`,
    );
    expect(tables.rows.map((r) => r.table_name)).toEqual([
      'brokers',
      'cluster',
      'consumer_offsets',
      'partitions',
      'schema_migrations',
      'topics',
    ]);

    const seq = await pool.query<{ id: string }>(`SELECT nextval('producer_id_seq') AS id`);
    expect(Number(seq.rows[0]?.id)).toBe(1);

    const cluster = await pool.query(`SELECT id, controller_epoch FROM cluster`);
    expect(cluster.rows).toEqual([{ id: 1, controller_epoch: '0' }]);
  });

  it('is idempotent and safe to run concurrently', async () => {
    const results = await Promise.all([runMigrations(pool), runMigrations(pool), runMigrations(pool)]);
    expect(results.flatMap((r) => r.applied)).toEqual(['0001_initial_schema']);
    const again = await runMigrations(pool);
    expect(again.applied).toEqual([]);
    const versions = await pool.query(`SELECT version, name FROM schema_migrations`);
    expect(versions.rows).toEqual([{ version: 1, name: 'initial_schema' }]);
  });

  it('enforces the schema constraints from the plan', async () => {
    await runMigrations(pool);
    await expect(pool.query(`INSERT INTO cluster (id) VALUES (2)`)).rejects.toThrow();
    await expect(
      pool.query(
        `INSERT INTO topics (name, topic_id, partition_count, replication_factor) VALUES ('t', gen_random_uuid(), 0, 1)`,
      ),
    ).rejects.toThrow(/check/i);
  });
});
