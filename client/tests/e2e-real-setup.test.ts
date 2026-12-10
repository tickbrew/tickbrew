import { spawn } from 'node:child_process';
import { describe, expect, it } from 'vitest';
import { awaitExit, completeLineAfter, killAndWait, watchChild } from '../e2e-real/setup-util.ts';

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
    const child = spawn('/nonexistent/tickbrew-bin', [], { stdio: 'ignore' });
    const t0 = Date.now();
    await expect(awaitExit(watchChild(child), 5_000, () => 'timeout')).rejects.toThrow(/failed to spawn.*ENOENT/);
    expect(Date.now() - t0).toBeLessThan(2_000);
  });
  it('returns the exit code of a normal child', async () => {
    const child = spawn('sh', ['-c', 'exit 3'], { stdio: 'ignore' });
    expect(await awaitExit(watchChild(child), 5_000, () => 'timeout')).toBe(3);
  });
  it('returns null for a signal death, not an error', async () => {
    const child = spawn('sleep', ['30'], { stdio: 'ignore' });
    const w = watchChild(child);
    child.kill('SIGKILL');
    expect(await awaitExit(w, 5_000, () => 'timeout')).toBeNull();
  });
  it('rejects with the timeout text', async () => {
    const child = spawn('sleep', ['30'], { stdio: 'ignore' });
    await expect(awaitExit(watchChild(child), 50, () => 'did not exit')).rejects.toThrow('did not exit');
    await killAndWait(child);
  });
});

describe('killAndWait', () => {
  it('returns only after the child exited', async () => {
    const child = spawn('sleep', ['30'], { stdio: ['ignore', 'pipe', 'pipe'] });
    await killAndWait(child);
    expect(child.signalCode).toBe('SIGKILL');
  });
  it('is bounded and harmless for a child that already exited', async () => {
    const child = spawn('sh', ['-c', 'exit 0'], { stdio: ['ignore', 'pipe', 'pipe'] });
    await new Promise((r) => child.once('close', r));
    await killAndWait(child, 200);
  });
});
