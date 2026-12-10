import path from 'node:path';
import { defineConfig } from '@playwright/test';

// The real project: the browser talks to `tickbrew serve` (release build) with a real engine. The two instances, their
// scratch directory and their ephemeral ports are managed by e2e-real/global-setup.ts.
const here = import.meta.dirname;

export default defineConfig({
  testDir: path.join(here, 'e2e-real'),
  testMatch: '*.spec.ts',
  globalSetup: path.join(here, 'e2e-real', 'global-setup.ts'),
  timeout: 90_000,
  workers: 1,
  fullyParallel: false,
  reporter: [['list']],
  use: { headless: true, viewport: { width: 1280, height: 720 } },
  projects: [{ name: 'real', use: { browserName: 'chromium' } }],
});
