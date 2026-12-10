// Pure helpers of the real-project infrastructure, kept free of Playwright and of the release binary so Vitest can pin
// them (tests/e2e-real-setup.test.ts).

import fs from 'node:fs';
import type { ChildProcess } from 'node:child_process';

/**
 * The text after `prefix` on the first line of `buf` that starts with it and is complete (terminated by `\n`).
 * A trailing partial line is never considered: its tail may still be on its way.
 */
export function completeLineAfter(buf: string, prefix: string): string | null {
  const end = buf.lastIndexOf('\n');
  if (end < 0) return null;
  for (const line of buf.slice(0, end).split('\n')) {
    if (line.startsWith(prefix)) return line.slice(prefix.length).trim();
  }
  return null;
}

/** Resolves when the child's stdio is closed (stderr drained) or after `ms`, whichever comes first. Never rejects. */
export function closedOrTimeout(child: ChildProcess, ms: number): Promise<void> {
  return new Promise((resolve) => {
    if (child.exitCode !== null || child.signalCode !== null) {
      // already exited: `close` may have fired already, so only wait for it when stdio is still open
      if (child.stderr === null || child.stderr.destroyed || child.stderr.readableEnded) return resolve();
    }
    const timer = setTimeout(resolve, ms);
    child.once('close', () => { clearTimeout(timer); resolve(); });
  });
}

/** Signal a whole process group; ESRCH and EPERM (none of our processes remain in it) count as gone. */
function signalGroup(pgid: number, sig: NodeJS.Signals): void {
  try { process.kill(-pgid, sig); } catch (e) {
    const code = (e as NodeJS.ErrnoException).code;
    if (code !== 'ESRCH' && code !== 'EPERM') throw e;
  }
}

/** True while any process of the group `pgid` still exists. */
export function groupAlive(pgid: number): boolean {
  try { process.kill(-pgid, 0); return true; } catch (e) {
    return (e as NodeJS.ErrnoException).code !== 'ESRCH'; // EPERM: the group exists
  }
}

/** Teardown view: EPERM means none of our processes remain, so it counts as gone like ESRCH. */
function groupPresent(pgid: number): boolean {
  try { process.kill(-pgid, 0); return true; } catch { return false; }
}

async function groupGone(pgid: number, ms: number): Promise<boolean> {
  const deadline = Date.now() + ms;
  while (groupPresent(pgid)) {
    if (Date.now() >= deadline) return false;
    await new Promise((r) => setTimeout(r, 25));
  }
  return true;
}

export interface KillOptions {
  /** The child leads its own process group (`detached: true`): SIGTERM the whole group, SIGKILL it after `termMs`. */
  group?: boolean;
  /** Grace period between the group SIGTERM and SIGKILL (default 10 s). */
  termMs?: number;
}

/** Children whose process group was confirmed gone: their pgid may be reused, so it is never signalled again. */
const reaped = new WeakSet<ChildProcess>();

/**
 * SIGKILL the child (if still running) and wait for its exit and stderr drain, bounded by `ms`.
 * With `group`, the whole process group is signalled (SIGTERM, then SIGKILL on timeout) and awaited, so no
 * grandchild (e.g. the engine of a serve) outlives the call.
 */
export async function killAndWait(child: ChildProcess, ms = 5_000, opts: KillOptions = {}): Promise<void> {
  const pgid = child.pid;
  if (opts.group && pgid !== undefined && pgid > 0) {
    if (!reaped.has(child)) {
      signalGroup(pgid, 'SIGTERM');
      let gone = await groupGone(pgid, opts.termMs ?? 10_000);
      if (!gone) {
        signalGroup(pgid, 'SIGKILL');
        gone = await groupGone(pgid, ms);
      }
      if (gone) reaped.add(child);
    }
    await closedOrTimeout(child, ms);
    return;
  }
  if (child.exitCode === null && child.signalCode === null) {
    const closed = closedOrTimeout(child, ms);
    child.kill('SIGKILL');
    await closed;
  } else {
    await closedOrTimeout(child, ms);
  }
}

/** Kill every group leader, wait for each group to be gone, and only then remove the scratch root. */
export async function teardownGroups(children: ChildProcess[], root: string, opts: KillOptions = {}): Promise<void> {
  try {
    await Promise.allSettled(children.map((c) => killAndWait(c, 5_000, { ...opts, group: true })));
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
}

export interface WatchedChild {
  /** Exit code (`null` for a signal death or a spawn error), resolved on `close`. */
  exited: Promise<number | null>;
  /** The error of a failed spawn (e.g. a missing binary), once it happened. */
  spawnError: () => Error | null;
}

export function watchChild(child: ChildProcess): WatchedChild {
  let failure: Error | null = null;
  // `exited` never rejects. A failed spawn usually emits `error` then `close`, but resolve on `error` too so a
  // missing `close` cannot hang the waiter; the first resolution wins.
  const exited = new Promise<number | null>((resolve) => {
    child.on('error', (e) => { failure = e; resolve(null); });
    child.on('close', (code) => resolve(failure ? null : code));
  });
  return { exited, spawnError: () => failure };
}

/**
 * Wait for the child to exit, at most `ms`. A spawn failure rejects at once naming the error (it is not a signal
 * death); a timeout calls `onTimeout` (kill, stderr) and rejects with its text.
 */
export async function awaitExit(w: WatchedChild, ms: number, onTimeout: () => string): Promise<number | null> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error(onTimeout())), ms); });
  try {
    const code = await Promise.race([w.exited, timeout]);
    const e = w.spawnError();
    if (e) throw new Error(`CLI failed to spawn: ${e.message}`);
    return code;
  } finally { clearTimeout(timer); }
}
