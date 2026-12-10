import { defineConfig } from '@playwright/test';
import {
  FAULT_COMMAND_LOG, FAULT_PORT, FAULT_RUNTIME, NORMAL_COMMAND_LOG, NORMAL_PORT, NORMAL_RUNTIME, SCRIPT_FILE, TICKBREW_BIN,
} from './e2e-real/env.ts';

// The real project: the browser talks to `tickbrew serve` (release build) with a real engine. Each instance has its
// own runtime directory (from a fresh mkdtemp, see e2e-real/env.ts) and its own ports.
const q = (s: string): string => `'${s.replace(/'/g, `'\\''`)}'`;

function serve(port: number, runtime: string, engineArgs: string[]): string {
  const args = ['serve', '--listen', `127.0.0.1:${port}`, '--static-dir', 'dist', '--runtime-dir', runtime];
  for (const a of engineArgs) args.push('--engine-arg', a);
  return [TICKBREW_BIN, ...args].map(q).join(' ');
}

const stop = { signal: 'SIGTERM', timeout: 5_000 } as const;

export default defineConfig({
  testDir: 'e2e-real',
  testMatch: '*.spec.ts',
  timeout: 90_000,
  workers: 1,
  fullyParallel: false,
  reporter: [['list']],
  use: { headless: true, viewport: { width: 1280, height: 720 } },
  webServer: [
    {
      // Normal instance: scripted quotes (deterministic fills) and an engine command log.
      command: serve(NORMAL_PORT, NORMAL_RUNTIME, ['--script', SCRIPT_FILE, '--command-log', NORMAL_COMMAND_LOG]),
      url: `http://127.0.0.1:${NORMAL_PORT}/`,
      reuseExistingServer: false,
      timeout: 60_000,
      gracefulShutdown: stop,
    },
    {
      // Fault instance (AC5): the engine logs the first submit and exits without answering.
      command: serve(FAULT_PORT, FAULT_RUNTIME, ['--fault', 'exit-after-receive', '--command-log', FAULT_COMMAND_LOG]),
      url: `http://127.0.0.1:${FAULT_PORT}/`,
      reuseExistingServer: false,
      timeout: 60_000,
      gracefulShutdown: stop,
    },
  ],
  projects: [{ name: 'real', use: { browserName: 'chromium' } }],
});
