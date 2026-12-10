// Shared layout of the real-Gateway Playwright project: ports, scratch directory and engine files.
// The config module is loaded by the Playwright main process and again by every worker, so the scratch directory
// is created once (by whoever loads this first) and handed on through an environment variable.

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

export const NORMAL_PORT = 7621;
export const FAULT_PORT = 7622;
export const NORMAL_URL = `http://127.0.0.1:${NORMAL_PORT}`;
export const FAULT_URL = `http://127.0.0.1:${FAULT_PORT}`;

/** The `tickbrew` release binary, relative to `client/` (the Playwright config directory). */
export const TICKBREW_BIN = path.resolve('../target/release/tickbrew');

function scratchRoot(): string {
  let dir = process.env['TICKBREW_REAL_DIR'];
  if (!dir) {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'tickbrew-real-'));
    process.env['TICKBREW_REAL_DIR'] = dir;
  }
  return dir;
}

export const ROOT = scratchRoot();

export const NORMAL_RUNTIME = path.join(ROOT, 'normal');
export const FAULT_RUNTIME = path.join(ROOT, 'fault');
export const NORMAL_COMMAND_LOG = path.join(ROOT, 'normal-commands.ndjson');
export const FAULT_COMMAND_LOG = path.join(ROOT, 'fault-commands.ndjson');
export const SCRIPT_FILE = path.join(ROOT, 'sawtooth.txt');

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

for (const dir of [NORMAL_RUNTIME, FAULT_RUNTIME]) fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
if (!fs.existsSync(SCRIPT_FILE)) fs.writeFileSync(SCRIPT_FILE, sawtooth());
