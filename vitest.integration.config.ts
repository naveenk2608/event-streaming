import { defineConfig, mergeConfig } from 'vitest/config';
import { sharedConfig } from './vitest.shared.js';

/** Integration tests: real brokers in-process against PostgreSQL and Redis from Docker Compose. */
export default mergeConfig(
  sharedConfig,
  defineConfig({
    test: {
      include: ['packages/*/test/**/*.int.test.ts', 'tests/integration/**/*.test.ts'],
      exclude: ['**/node_modules/**'],
      environment: 'node',
      testTimeout: 60_000,
      hookTimeout: 60_000,
      fileParallelism: false,
    },
  }),
);
