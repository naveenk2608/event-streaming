import { defineConfig, mergeConfig } from 'vitest/config';
import { sharedConfig } from './vitest.shared.js';

/** Unit tests: fast, no databases, no child processes. */
export default mergeConfig(
  sharedConfig,
  defineConfig({
    test: {
      include: ['packages/*/test/**/*.test.ts'],
      exclude: ['**/*.int.test.ts', '**/*.chaos.test.ts', 'packages/dashboard/**', '**/node_modules/**'],
      environment: 'node',
      testTimeout: 30_000,
    },
  }),
);
