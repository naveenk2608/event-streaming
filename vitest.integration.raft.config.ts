import { defineConfig, mergeConfig } from 'vitest/config';
import integration from './vitest.integration.config.js';

/**
 * The integration suite with the brokers in Raft mode (Phase 9, ADR 0006): the controller runs on an
 * embedded Raft quorum and the brokers use no PostgreSQL or Redis. Lease-only tests skip themselves.
 */
export default mergeConfig(
  integration,
  defineConfig({
    test: {
      env: { TRIB_TEST_CONTROLLER_MODE: 'raft' },
    },
  }),
);
