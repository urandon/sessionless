import { defineConfig } from '@playwright/test';

import base from './playwright.config';

const baseURL = 'http://127.0.0.1:4179';

export default defineConfig({
  ...base,
  testDir: './e2e-produced',
  retries: 0,
  outputDir: '../.build/produced-citations-browser',
  use: { ...base.use, baseURL },
  webServer: {
    command: 'npm run dev -- --host 127.0.0.1 --port 4179 --strictPort',
    url: baseURL,
    reuseExistingServer: false,
    timeout: 120_000,
  },
});
