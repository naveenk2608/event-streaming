import { defineConfig, mergeConfig } from 'vitest/config';
import { sharedConfig } from './vitest.shared.js';

/** Chaos tests: brokers in containers, killed and paused under load. Linux CI only. */
export default mergeConfig(
  sharedConfig,
  defineConfig({
    test: {
      include: ['tests/chaos/**/*.test.ts'],
      exclude: ['**/node_modules/**'],
      environment: 'node',
      testTimeout: 600_000,
      hookTimeout: 300_000,
      fileParallelism: false,
      passWithNoTests: true,
    },
  }),
);
