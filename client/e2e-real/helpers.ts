import fs from 'node:fs';
import path from 'node:path';
import { spawn, type ChildProcess } from 'node:child_process';
import { expect, request, type APIRequestContext, type Browser, type BrowserContext, type Page } from '@playwright/test';
import { WebSocket } from 'ws';
import { SCRIPT_BAND, SHOTS_DIR, TICKBREW_BIN } from './env.ts';
import { awaitExit, killAndWait, watchChild, type WatchedChild } from './setup-util.ts';

/** Canonical names of the development configuration's simulated accounts (alice owns SIM-001, bob SIM-002). */
export const SIM1 = 'adapter:/sim/TickBrew/sim/SIM-001';
export const SIM2 = 'adapter:/sim/TickBrew/sim/SIM-002';
/** HTTP path (without the `/v1/ns/` prefix) of a canonical name: the scheme colon is dropped, nothing is re-encoded. */
export const http = (canonical: string): string => canonical.replace(/^([a-z]+):/, '$1');
export const nsPath = (canonical: string): string => `/v1/ns/${http(canonical)}`;

export type Token = 'dev-alice' | 'dev-bob';
export const VIEWPORT = { width: 1280, height: 720 };

export interface Order {
  command_id: string; path: string; symbol: string; side: string; price: string; state: string;
  reason: string | null; unknown_reason: string | null; late: boolean;
  order_type?: string; quantity?: string; filled_quantity?: string; avg_px?: string | null;
  fills: Array<{ price: string; quantity: string; ts_event: number; trade_id?: string; position_id?: string }>;
  history: Array<{ state: string; ts_event?: number; ts_gateway?: number }>;
}

export async function shot(page: Page, name: string): Promise<void> {
  fs.mkdirSync(SHOTS_DIR, { recursive: true });
  await page.screenshot({ path: path.join(SHOTS_DIR, `${name}.png`) });
}
export const rows = (page: Page) => page.getByTestId('order-row');
export const rowOf = (page: Page, commandId: string) => page.locator(`tr[data-command-id="${commandId}"]`);
export const tb = (page: Page) => page.evaluate(() => (window as unknown as {
  __tickbrew: {
    lines: Array<{ id: string; kind: string; price: string; label: string }>;
    markers: Array<{ id: string; orderId: string; price: string; label: string }>;
  };
}).__tickbrew);

/**
 * Collects what a test opens (API contexts, browser contexts, CLI children, best-effort undo steps) so a `finally`
 * releases everything, in reverse order, even when the test failed half way. Cleanup errors never mask the test's.
 */
export class Scope {
  private fns: Array<() => unknown> = [];
  add(fn: () => unknown): void { this.fns.push(fn); }
  async api(baseURL: string, token: Token | null): Promise<APIRequestContext> {
    const ctx = await api(baseURL, token);
    this.add(() => ctx.dispose());
    return ctx;
  }
  async user(browser: Browser): Promise<{ context: BrowserContext; page: Page }> {
    const u = await newUser(browser);
    this.add(() => u.context.close());
    return u;
  }
  cli(server: string, token: Token | null, args: string[]): Cli {
    const c = runCli(server, token, args);
    this.add(() => killAndWait(c.child));
    return c;
  }
  async close(): Promise<void> {
    for (const fn of this.fns.reverse()) {
      try { await fn(); } catch { /* best effort */ }
    }
    this.fns = [];
  }
}

/** Same format as the client panel (HH:MM:SS.mmm, UTC). */
export const formatTs = (ns: number): string => new Date(Math.round(ns / 1e6)).toISOString().slice(11, 23);

export const bearer = (token: Token) => ({ Authorization: `Bearer ${token}` });

/** An HTTP client of one gateway as one user (the contract's `request` contexts). */
export function api(baseURL: string, token: Token | null): Promise<APIRequestContext> {
  return request.newContext({ baseURL, extraHTTPHeaders: token ? bearer(token) : {} });
}

export async function orders(ctx: APIRequestContext, account = SIM1): Promise<Order[]> {
  const r = await ctx.get(`${nsPath(account)}/orders`);
  expect(r.status()).toBe(200);
  return ((await r.json()) as { orders: Order[] }).orders;
}

export const grant = (ctx: APIRequestContext, user: string) =>
  ctx.post(nsPath(SIM1), { data: { op: 'grant', user, rights: ['read'] } });
export const revoke = (ctx: APIRequestContext, user: string) =>
  ctx.post(nsPath(SIM1), { data: { op: 'revoke', user } });

export function submitBody(price: string, commandId: string): Record<string, string> {
  return { op: 'submit', command_id: commandId, instrument: 'cfd/SYN', side: 'buy', order_type: 'limit', quantity: '1', price };
}

/** The engine command log: one NDJSON line per command the engine received. Missing file means no command. */
export function commandLog(file: string): Array<Record<string, unknown>> {
  if (!fs.existsSync(file)) return [];
  return fs.readFileSync(file, 'utf8').split('\n').filter((l) => l.trim() !== '').map((l) => JSON.parse(l) as Record<string, unknown>);
}

/** A browser context (one user) with its page, not yet navigated, so callers can install routes first. */
export async function newUser(browser: Browser): Promise<{ context: BrowserContext; page: Page }> {
  const context = await browser.newContext({ viewport: VIEWPORT });
  const page = await context.newPage();
  trackOrdersWatches(page);
  return { context, page };
}

// ---- the page's `orders` watch: has its snapshot been delivered? ----

interface OrdersSocket { account: string; snapshot: boolean; closed: boolean }
const ordersSockets = new WeakMap<Page, OrdersSocket[]>();

function trackOrdersWatches(page: Page): void {
  const list: OrdersSocket[] = [];
  ordersSockets.set(page, list);
  page.on('websocket', (ws) => {
    const m = /^\/v1\/ns\/(adapter\/.+)\/orders$/.exec(new URL(ws.url()).pathname);
    if (!m) return;
    const sock: OrdersSocket = { account: m[1]!, snapshot: false, closed: false };
    list.push(sock);
    ws.on('framereceived', (f) => {
      try { if (typeof f.payload === 'string' && (JSON.parse(f.payload) as { type?: string }).type === 'snapshot') sock.snapshot = true; } catch { /* not JSON */ }
    });
    ws.on('close', () => { sock.closed = true; });
  });
}

/**
 * Wait until the page's current `orders` watch of `account` has delivered its `snapshot`. Submit only after this, so
 * every state of the order reaches the page as a live `order_update` frame.
 */
export async function ordersReady(page: Page, account = SIM1): Promise<void> {
  await expect.poll(() => {
    const s = [...(ordersSockets.get(page) ?? [])].reverse().find((x) => x.account === http(account));
    return s !== undefined && s.snapshot && !s.closed;
  }, { timeout: 15_000, message: `orders watch of ${account} delivered its snapshot` }).toBe(true);
}

const OWN_ACCOUNT: Record<Token, string> = { 'dev-alice': SIM1, 'dev-bob': SIM2 };

/** Open the app as `token` and wait until the connection, the user's own account and the chart canvas are up. */
export async function openApp(page: Page, baseURL: string, token: Token): Promise<void> {
  if (!baseURL) throw new Error('no server URL: the real project must run through its globalSetup');
  await page.goto(`${baseURL}/`);
  if (token !== 'dev-alice') await page.selectOption('#user', token);
  // the page clears the previous user's accounts when the user changes, so this option is the new user's
  await expect(page.locator(`#account option[value="${OWN_ACCOUNT[token]}"]`)).toBeAttached({ timeout: 15_000 });
  await expect(page.getByTestId('conn')).toHaveText('connected');
  await page.waitForSelector('#chart canvas', { timeout: 20_000 });
}

/**
 * Right-click inside the chart until the menu offers a buy price in `[lo, hi]` (any price when no band is given).
 * The crosshair price needs a mouse move first and the chart needs data, so each attempt moves, clicks and checks;
 * a menu outside the band is closed and the next attempt uses another height.
 */
export async function openBuyMenu(page: Page, band: { lo: number; hi: number } | null = SCRIPT_BAND): Promise<string> {
  const box = (await page.locator('#chart').boundingBox())!;
  const fractions = [0.45, 0.35, 0.55, 0.25, 0.5, 0.4, 0.3, 0.6];
  let attempt = 0;
  let price = '';
  await expect(async () => {
    const x = box.x + box.width * 0.45;
    const y = box.y + box.height * fractions[attempt++ % fractions.length]!;
    await page.mouse.move(x - 20, y);
    await page.mouse.move(x, y);
    await page.mouse.click(x, y, { button: 'right' });
    const buy = page.locator('#menu button[data-side="buy"]');
    await expect(buy).toBeVisible({ timeout: 1500 });
    const label = await buy.innerText();
    const m = /^Buy limit 1 @ (\d+\.\d\d)$/.exec(label);
    if (!m) throw new Error(`unexpected menu label ${label}`);
    const p = Number(m[1]);
    if (band && (p < band.lo || p > band.hi)) {
      await page.keyboard.press('Escape');
      await expect(page.locator('#menu')).toBeHidden();
      throw new Error(`price ${m[1]} outside [${band.lo}, ${band.hi}]`);
    }
    price = m[1]!;
  }).toPass({ timeout: 30_000, intervals: [100, 250, 500, 1000] });
  return price;
}

/** Right-click, choose "Buy limit 1 @ <price>" and return the price shown. */
export async function placeBuy(page: Page, band: { lo: number; hi: number } | null = SCRIPT_BAND): Promise<string> {
  const price = await openBuyMenu(page, band);
  await page.locator('#menu button[data-side="buy"]').click();
  await expect(page.locator('#menu')).toBeHidden();
  return price;
}

/** The command ids of the order rows currently shown. */
export const rowIds = (page: Page): Promise<string[]> => rows(page).evaluateAll((els) => els.map((e) => (e as HTMLElement).dataset['commandId']!));

// ---- raw WebSocket watch (status codes and timing the browser cannot expose) ----

export interface WsOutcome { status: number | null; opened: boolean }

/** Try a watch handshake. Returns the HTTP status of a refusal, or `opened` when the upgrade succeeded. */
export function tryWatch(baseURL: string, p: string, token: Token | null): Promise<WsOutcome> {
  const url = `${baseURL.replace(/^http/, 'ws')}/v1/ns/${p}`;
  const protocols = token ? ['tickbrew.v1', `bearer.${token}`] : ['tickbrew.v1'];
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, protocols);
    let settled = false;
    const timer = setTimeout(() => { settled = true; ws.terminate(); reject(new Error('watch handshake timed out')); }, 10_000);
    ws.on('unexpected-response', (_req, res) => { settled = true; clearTimeout(timer); res.resume(); resolve({ status: res.statusCode ?? null, opened: false }); });
    ws.on('open', () => { settled = true; clearTimeout(timer); ws.close(); resolve({ status: 101, opened: true }); });
    ws.on('error', (e) => { if (settled) return; settled = true; clearTimeout(timer); reject(e); });
  });
}

// ---- the `tickbrew` CLI as a child process ----

export interface Cli {
  /** Parsed stdout lines with the time (ms epoch) each one arrived. */
  lines: Array<{ at: number; text: string; json: Record<string, unknown> | null }>;
  exited: Promise<number | null>;
  watched: WatchedChild;
  child: ChildProcess;
  stderr: () => string;
}

/** Start `tickbrew <args>`; the token travels in `TICKBREW_TOKEN`, never in argv. */
export function runCli(server: string, token: Token | null, args: string[]): Cli {
  const env: NodeJS.ProcessEnv = { ...process.env, TICKBREW_SERVER: server };
  delete env['TICKBREW_TOKEN'];
  if (token) env['TICKBREW_TOKEN'] = token;
  const child = spawn(TICKBREW_BIN, args, { env, stdio: ['ignore', 'pipe', 'pipe'] });
  const watched = watchChild(child);
  const lines: Cli['lines'] = [];
  let buf = '';
  let err = '';
  child.stdout!.setEncoding('utf8');
  child.stdout!.on('data', (chunk: string) => {
    buf += chunk;
    let nl: number;
    while ((nl = buf.indexOf('\n')) >= 0) {
      const text = buf.slice(0, nl);
      buf = buf.slice(nl + 1);
      let json: Record<string, unknown> | null = null;
      try { json = JSON.parse(text) as Record<string, unknown>; } catch { /* not JSON */ }
      lines.push({ at: Date.now(), text, json });
    }
  });
  child.stderr!.setEncoding('utf8');
  child.stderr!.on('data', (c: string) => { err += c; });
  child.on('error', (e) => { err += `spawn error: ${e.message}\n`; });
  return { lines, exited: watched.exited, watched, child, stderr: () => err };
}

/** Wait for the CLI to exit, at most `ms`; a timeout names the CLI's stderr and kills the child, a spawn error rejects. */
export function cliExit(cli: Cli, ms = 5_000): Promise<number | null> {
  return awaitExit(cli.watched, ms, () => {
    cli.child.kill('SIGKILL');
    return `CLI did not exit within ${ms} ms; stderr: ${JSON.stringify(cli.stderr())}`;
  });
}
