import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './packages/dashboard/test',
  use: { baseURL: 'http://127.0.0.1:5173' },
  webServer: {
    command: 'npm run dev -w @tributary/dashboard',
    url: 'http://127.0.0.1:5173',
    reuseExistingServer: true,
  },
});
