import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: 'e2e',
  timeout: 60_000,
  workers: 1,
  reporter: [['list']],
  use: { baseURL: 'http://127.0.0.1:7611', headless: true, viewport: { width: 1280, height: 720 } },
  webServer: {
    command: 'node mock/run.ts --port 7611 --static-dir dist',
    url: 'http://127.0.0.1:7611/',
    reuseExistingServer: false,
    timeout: 30_000,
  },
  projects: [{ name: 'chromium', use: { browserName: 'chromium' } }],
});
