// Shared layout of the real-Gateway Playwright project. This module has no side effects: the scratch directory, the
// two `tickbrew serve` instances and their (ephemeral) ports belong to `global-setup.ts`, which hands the URLs and
// file paths to the workers through environment variables read here.

import path from 'node:path';

const HERE = import.meta.dirname; // client/e2e-real

export const CLIENT_DIR = path.resolve(HERE, '..');
export const REPO_ROOT = path.resolve(CLIENT_DIR, '..');
export const DIST_DIR = path.join(CLIENT_DIR, 'dist');
export const SHOTS_DIR = path.join(HERE, 'screenshots');

/** The `tickbrew` binary: `TICKBREW_BIN` when set, else the release binary, honouring `CARGO_TARGET_DIR` like `scripts/demo.sh`. */
export const TICKBREW_BIN = process.env['TICKBREW_BIN'] ?? path.join(
  process.env['CARGO_TARGET_DIR'] ? path.resolve(process.env['CARGO_TARGET_DIR']) : path.join(REPO_ROOT, 'target'),
  'release',
  'tickbrew',
);

/** Environment variable names set by `global-setup.ts` for the workers. */
export const ENV = {
  normalUrl: 'TICKBREW_REAL_NORMAL_URL',
  faultUrl: 'TICKBREW_REAL_FAULT_URL',
  normalLog: 'TICKBREW_REAL_NORMAL_LOG',
  faultLog: 'TICKBREW_REAL_FAULT_LOG',
} as const;

// Empty while Playwright only lists or loads the specs in its main process; set when the workers load them.
export const NORMAL_URL = process.env[ENV.normalUrl] ?? '';
export const FAULT_URL = process.env[ENV.faultUrl] ?? '';
export const NORMAL_COMMAND_LOG = process.env[ENV.normalLog] ?? '';
export const FAULT_COMMAND_LOG = process.env[ENV.faultLog] ?? '';

/**
 * Deterministic quote script for the normal instance: every 5 s (20 steps of 250 ms) the bid sits at 101.00 for 18
 * steps and dips to 100.00 for 2 steps (ask = bid + one tick). A buy limit between 100.25 and 101.25 therefore
 * fills within one cycle, and every 5 s candle spans 100.00 to 101.00.
 */
export function sawtooth(cycles = 600): string {
  const cycle = [...Array<string>(18).fill('101.00'), '100.00', '100.00'];
  return Array.from({ length: cycles }, () => cycle.join('\n')).join('\n') + '\n';
}

export const SCRIPT_BAND = { lo: 100.25, hi: 101.25 };
