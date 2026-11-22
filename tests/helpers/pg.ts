import { randomBytes } from 'node:crypto';
import pg from 'pg';

/** The admin connection used to create and drop throwaway databases. */
export const adminPgUrl =
  process.env.TRIB_PG_URL ?? 'postgres://tributary:tributary@localhost:5432/tributary';

export interface TestDatabase {
  url: string;
  name: string;
  drop: () => Promise<void>;
}

/** Creates an empty database with a random name, so tests never share state. */
export async function createTestDatabase(): Promise<TestDatabase> {
  const name = `trib_test_${randomBytes(6).toString('hex')}`;
  const admin = new pg.Client({ connectionString: adminPgUrl });
  await admin.connect();
  try {
    await admin.query(`CREATE DATABASE ${name}`);
  } finally {
    await admin.end();
  }
  const url = new URL(adminPgUrl);
  url.pathname = `/${name}`;
  return {
    url: url.toString(),
    name,
    drop: async () => {
      const c = new pg.Client({ connectionString: adminPgUrl });
      await c.connect();
      try {
        await c.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
      } finally {
        await c.end();
      }
    },
  };
}
