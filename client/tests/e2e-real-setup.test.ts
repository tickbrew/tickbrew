import { EventEmitter } from 'node:events';
import { spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { describe, expect, it, vi } from 'vitest';
import { awaitExit, closedOrTimeout, completeLineAfter, groupAlive, killAndWait, teardownGroups, watchChild } from '../e2e-real/setup-util.ts';

const P = 'tickbrew: listening on http://';

describe('completeLineAfter', () => {
  it('finds the URL in a complete line', () => {
    expect(completeLineAfter(`${P}127.0.0.1:4242\n`, P)).toBe('127.0.0.1:4242');
  });
  it('ignores a trailing partial line (split across chunks)', () => {
    expect(completeLineAfter(`${P}127.0.0.1:42`, P)).toBeNull();
    expect(completeLineAfter(`noise\n${P}127.0.0.1:42`, P)).toBeNull();
    expect(completeLineAfter(`${P}127.0.0.1:42` + '42\n', P)).toBe('127.0.0.1:4242');
  });
  it('skips other lines and tolerates CRLF', () => {
    expect(completeLineAfter(`a\nb\n${P}[::1]:9\r\nc`, P)).toBe('[::1]:9');
    expect(completeLineAfter('a\nb\n', P)).toBeNull();
  });
});

describe('awaitExit / watchChild', () => {
  it('rejects promptly naming the spawn error of a missing binary', async () => {
    const child = spawn('/nonexistent/tickbrew-bin', [], { stdio: ['ignore', 'pipe', 'pipe'] });
    const t0 = Date.now();
    await expect(awaitExit(watchChild(child), 5_000, () => 'timeout')).rejects.toThrow(/failed to spawn.*ENOENT/);
    expect(Date.now() - t0).toBeLessThan(2_000);
  });
  it('rejects on a spawn error even when no close follows', async () => {
    const fake = new EventEmitter() as ChildProcess;
    const w = watchChild(fake);
    fake.emit('error', new Error('boom'));
    await expect(awaitExit(w, 5_000, () => 'timeout')).rejects.toThrow('CLI failed to spawn: boom');
  });
  it('returns the exit code of a normal child', async () => {
    const child = spawn('sh', ['-c', 'exit 3'], { stdio: 'ignore' });
    expect(await awaitExit(watchChild(child), 5_000, () => 'timeout')).toBe(3);
  });
  it('returns null for a signal death, not an error', async () => {
    const child = spawn('sleep', ['30'], { stdio: 'ignore' });
    try {
      const w = watchChild(child);
      child.kill('SIGKILL');
      expect(await awaitExit(w, 5_000, () => 'timeout')).toBeNull();
    } finally { await killAndWait(child); }
  });
  it('rejects with the timeout text', async () => {
    const child = spawn('sleep', ['30'], { stdio: 'ignore' });
    try {
      await expect(awaitExit(watchChild(child), 50, () => 'did not exit')).rejects.toThrow('did not exit');
    } finally { await killAndWait(child); }
  });
});

describe('killAndWait', () => {
  it('returns only after the child exited', async () => {
    const child = spawn('sleep', ['30'], { stdio: ['ignore', 'pipe', 'pipe'] });
    try {
      await killAndWait(child);
      expect(child.signalCode).toBe('SIGKILL');
    } finally { await killAndWait(child); }
  });
  it('is bounded and harmless for a child that already exited', async () => {
    const child = spawn('sh', ['-c', 'exit 0'], { stdio: ['ignore', 'pipe', 'pipe'] });
    await new Promise((r) => child.once('close', r));
    const t0 = Date.now();
    await killAndWait(child, 2_000);
    expect(Date.now() - t0).toBeLessThan(500);
  });
});

describe('closedOrTimeout', () => {
  it('resolves only after the stderr of an exiting child was fully captured', async () => {
    const child = spawn('sh', ['-c', 'echo first >&2; echo second >&2; exit 1'], { stdio: ['ignore', 'pipe', 'pipe'] });
    let err = '';
    child.stderr!.setEncoding('utf8');
    child.stderr!.on('data', (c: string) => { err += c; });
    await closedOrTimeout(child, 5_000);
    expect(err).toBe('first\nsecond\n');
  });
});

describe('process-group teardown', () => {
  const gone = (pid: number): boolean => { try { process.kill(pid, 0); return false; } catch (e) { return (e as NodeJS.ErrnoException).code === 'ESRCH'; } };
  const standIn = (): ChildProcess => spawn('sh', ['-c', 'trap "" TERM; sleep 300 </dev/null >/dev/null 2>&1 & echo $!; wait'], { detached: true, stdio: ['ignore', 'pipe', 'pipe'] });
  const firstLine = (child: ChildProcess): Promise<string> => new Promise((resolve) => {
    let buf = '';
    child.stdout!.setEncoding('utf8');
    child.stdout!.on('data', (c: string) => { buf += c; if (buf.includes('\n')) resolve(buf.split('\n')[0]!); });
  });

  it('kills a SIGTERM-ignoring leader and its grandchild, then removes the scratch root', async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'tbr-test-'));
    // stand-in for serve + engine: the leader ignores SIGTERM and so does its grandchild (inherited)
    const child = standIn();
    const pgid = child.pid!;
    let confirmed = false;
    try {
      const grandchild = Number(await firstLine(child));
      expect(gone(grandchild)).toBe(false);
      await teardownGroups([child], root, { termMs: 300 });
      confirmed = true;
      expect(child.signalCode).toBe('SIGKILL'); // SIGTERM was ignored, so teardown escalated
      expect(groupAlive(pgid)).toBe(false);
      expect(gone(grandchild)).toBe(true);
      expect(fs.existsSync(root)).toBe(false);
    } finally {
      if (!confirmed) { try { process.kill(-pgid, 'SIGKILL'); } catch { /* already gone */ } }
      fs.rmSync(root, { recursive: true, force: true });
    }
  });
  it('treats an already-gone group as success, promptly', async () => {
    const child = spawn('sh', ['-c', 'exit 0'], { detached: true, stdio: ['ignore', 'pipe', 'pipe'] });
    await new Promise((r) => child.once('close', r));
    const t0 = Date.now();
    await killAndWait(child, 1_000, { group: true, termMs: 5_000 });
    expect(Date.now() - t0).toBeLessThan(1_000);
    expect(groupAlive(child.pid!)).toBe(false);
  });
  it('never re-signals a group already confirmed gone', async () => {
    const child = standIn();
    const pgid = child.pid!;
    try {
      await firstLine(child);
      await killAndWait(child, 1_000, { group: true, termMs: 300 });
      const spy = vi.spyOn(process, 'kill');
      await killAndWait(child, 1_000, { group: true, termMs: 300 });
      expect(spy.mock.calls.filter(([pid]) => pid === -pgid)).toEqual([]);
      spy.mockRestore();
    } finally {
      vi.restoreAllMocks();
      try { process.kill(-pgid, 'SIGKILL'); } catch { /* already gone */ }
    }
  });
});
