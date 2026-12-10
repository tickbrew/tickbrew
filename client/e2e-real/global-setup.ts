// Starts the two `tickbrew serve` instances of the real project (no shell, ephemeral ports) and returns the teardown
// that stops them and removes the scratch directory. Nothing here runs at import time.

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn, type ChildProcess } from 'node:child_process';
import { DIST_DIR, ENV, sawtooth, TICKBREW_BIN } from './env.ts';
import { closedOrTimeout, completeLineAfter, killAndWait } from './setup-util.ts';

interface Instance { child: ChildProcess; url: string; stderr: () => string }

const LISTENING = 'tickbrew: listening on http://';

function start(name: string, args: string[], spawned: ChildProcess[]): Promise<Instance> {
  const child = spawn(TICKBREW_BIN, args, { stdio: ['ignore', 'pipe', 'pipe'] });
  spawned.push(child);
  let err = '';
  child.stderr!.setEncoding('utf8');
  child.stderr!.on('data', (c: string) => { err += c; });
  const stderr = () => err;
  return new Promise((resolve, reject) => {
    let buf = '';
    let settled = false;
    // The first path to commit (success, timeout, spawn error, early exit) wins; stdout keeps draining either way.
    const commit = (): boolean => {
      if (settled) return false;
      settled = true;
      clearTimeout(timer);
      child.stdout!.off('data', onData);
      child.stdout!.resume();
      child.removeAllListeners('exit');
      child.removeAllListeners('error');
      return true;
    };
    // Kill, wait for the exit and the stderr drain (bounded), and only then build the message.
    const fail = (why: string) => {
      if (!commit()) return;
      void killAndWait(child).then(() => reject(new Error(`${name}: ${why}\nstderr:\n${err}`)));
    };
    const onData = (chunk: string) => {
      buf += chunk;
      const addr = completeLineAfter(buf, LISTENING);
      if (addr !== null && commit()) resolve({ child, url: `http://${addr}`, stderr });
    };
    const timer = setTimeout(() => fail('no "listening on" line within 60 s'), 60_000);
    child.on('error', (e) => fail(`cannot start ${TICKBREW_BIN}: ${e.message}`));
    child.on('exit', (code, sig) => {
      if (!commit()) return;
      // the exit can precede the last stderr chunks: let them drain before reporting
      void closedOrTimeout(child, 5_000).then(() => reject(new Error(`${name}: exited before listening (code ${code}, signal ${sig})\nstderr:\n${err}`)));
    });
    child.stdout!.setEncoding('utf8');
    child.stdout!.on('data', onData);
  });
}

function stop(i: Instance): Promise<void> {
  return new Promise((resolve) => {
    if (i.child.exitCode !== null || i.child.signalCode !== null) return resolve();
    const kill = setTimeout(() => i.child.kill('SIGKILL'), 10_000);
    i.child.once('exit', () => { clearTimeout(kill); resolve(); });
    i.child.kill('SIGTERM');
  });
}

export default async function globalSetup(): Promise<() => Promise<void>> {
  if (!fs.existsSync(TICKBREW_BIN)) {
    throw new Error(`release binary not found at ${TICKBREW_BIN}; run "cargo build --release -p tickbrew" first (set CARGO_TARGET_DIR if it lives elsewhere)`);
  }
  if (!fs.existsSync(path.join(DIST_DIR, 'index.html'))) {
    throw new Error(`client build not found at ${DIST_DIR}; run "npm run build" first`);
  }
  // Short name: the runtime directories hold Unix sockets, whose paths are limited to about 100 bytes.
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'tbr-'));
  const started: Instance[] = [];
  const spawned: ChildProcess[] = []; // every child, including those whose start() rejected
  const teardown = async (): Promise<void> => {
    await Promise.all(started.map(stop));
    await Promise.all(spawned.map((c) => killAndWait(c)));
    fs.rmSync(root, { recursive: true, force: true });
  };
  try {
    const script = path.join(root, 'sawtooth.txt');
    fs.writeFileSync(script, sawtooth());
    const normalLog = path.join(root, 'normal-commands.ndjson');
    const faultLog = path.join(root, 'fault-commands.ndjson');
    const serve = (runtime: string, engineArgs: string[]): string[] => {
      fs.mkdirSync(runtime, { recursive: true, mode: 0o700 });
      const args = ['serve', '--listen', '127.0.0.1:0', '--static-dir', DIST_DIR, '--runtime-dir', runtime];
      for (const a of engineArgs) args.push('--engine-arg', a);
      return args;
    };
    // Normal instance: scripted quotes (deterministic fills) and an engine command log.
    const normalP = start('normal', serve(path.join(root, 'n'), ['--script', `SYN=${script}`, '--command-log', normalLog]), spawned);
    // Fault instance (AC5): the engine logs the first submit and exits without answering.
    const faultP = start('fault', serve(path.join(root, 'f'), ['--fault', 'exit-after-receive', '--command-log', faultLog]), spawned);
    const results = await Promise.allSettled([normalP, faultP]);
    for (const r of results) if (r.status === 'fulfilled') started.push(r.value);
    const bad = results.find((r): r is PromiseRejectedResult => r.status === 'rejected');
    if (bad) throw bad.reason;
    process.env[ENV.normalUrl] = started[0]!.url;
    process.env[ENV.faultUrl] = started[1]!.url;
    process.env[ENV.normalLog] = normalLog;
    process.env[ENV.faultLog] = faultLog;
  } catch (e) {
    await teardown();
    throw e;
  }
  return teardown;
}
