import { fileURLToPath } from 'node:url';
import type { ViteUserConfig } from 'vitest/config';

const packagesDir = fileURLToPath(new URL('./packages/', import.meta.url));

/** Resolve @tributary/<pkg> to its TypeScript source so tests never need a build first. */
export const sharedConfig: ViteUserConfig = {
  resolve: {
    alias: [{ find: /^@tributary\/([a-z-]+)$/, replacement: `${packagesDir}$1/src/index.ts` }],
  },
};
