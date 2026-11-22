import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { loadMigrations } from '@tributary/controller';

describe('loadMigrations', () => {
  let dir: string;
  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'trib-migrations-'));
  });
  afterEach(async () => {
    await rm(dir, { recursive: true, force: true });
  });

  it('ships the initial schema as version 1', async () => {
    const migrations = await loadMigrations();
    expect(migrations[0]).toMatchObject({ version: 1, name: 'initial_schema' });
    expect(migrations[0]?.sql).toMatch(/CREATE TABLE partitions/);
  });

  it('sorts by version number, not by file name text', async () => {
    await writeFile(join(dir, '0010_ten.sql'), 'SELECT 10;');
    await writeFile(join(dir, '0002_two.sql'), 'SELECT 2;');
    await writeFile(join(dir, 'README.md'), 'not a migration');
    const migrations = await loadMigrations(dir);
    expect(migrations.map((m) => [m.version, m.name])).toEqual([
      [2, 'two'],
      [10, 'ten'],
    ]);
  });

  it('rejects duplicate versions and badly named SQL files', async () => {
    await writeFile(join(dir, '0001_a.sql'), 'SELECT 1;');
    await writeFile(join(dir, '0001_b.sql'), 'SELECT 1;');
    await expect(loadMigrations(dir)).rejects.toThrow(/duplicate migration version 1/i);
    await rm(join(dir, '0001_b.sql'));
    await writeFile(join(dir, 'add-index.sql'), 'SELECT 1;');
    await expect(loadMigrations(dir)).rejects.toThrow(/add-index\.sql/);
  });
});
