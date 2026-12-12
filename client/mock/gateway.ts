// Mock Gateway for development and tests. Implements the namespace v2 surface the client uses (docs/namespace-v2.md,
// docs/gateway-api-v1.md): `search:`, accounts (read, grant, revoke), instrument entries, quotes, orders; plus a
// /__mock control API for scenarios. Listing levels, balance and positions are not mocked. Not part of the product.
//
// Run: node mock/run.ts [--port 7600] [--static-dir dist]

import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { WebSocketServer, type WebSocket } from 'ws';

type Json = Record<string, unknown>;
export type Scenario = 'fill' | 'partial' | 'denied' | 'rejected' | 'unknown' | 'manual' | 'post_failure';

const TOKENS: Record<string, string> = { 'dev-alice': 'alice', 'dev-bob': 'bob' };

export const SIM1 = 'adapter:/sim/TickBrew/sim/SIM-001';
export const SIM2 = 'adapter:/sim/TickBrew/sim/SIM-002';
export const CTRADER = 'adapter:/cTrader/Fusion%20Markets/demo/10161651';
const INITIAL_OWNERS: Record<string, string> = { [SIM1]: 'alice', [SIM2]: 'bob', [CTRADER]: 'alice' };

interface MockAccount { path: string; adapter: string; broker: string; environment: string; number: string }
const seg = (s: string): string => decodeURIComponent(s);
const accountOf = (path: string): MockAccount => {
  const [adapter, broker, environment, number] = path.slice('adapter:/'.length).split('/').map(seg) as [string, string, string, string];
  return { path, adapter, broker, environment, number };
};
const INITIAL_ACCOUNTS: MockAccount[] = [SIM1, SIM2, CTRADER].map(accountOf);

/** `bid`, `step`, `spread` and `clamp` are integers in units of 10^-digits; `sizes: false` models a source without sizes. */
interface MockInstrument {
  kind: string; symbol: string; description: string; digits: number; tick: string; base: number; step: number; spread: number; sizes: boolean;
}
const SYN: MockInstrument = { kind: 'cfd', symbol: 'SYN', description: 'Synthetic instrument', digits: 2, tick: '0.25', base: 10000, step: 5, spread: 25, sizes: true };
const INITIAL_INSTRUMENTS: Record<string, MockInstrument[]> = {
  [SIM1]: [SYN],
  [SIM2]: [SYN],
  [CTRADER]: [
    { kind: 'cfd', symbol: 'EURUSD', description: 'Euro vs US Dollar', digits: 5, tick: '0.00001', base: 108500, step: 5, spread: 10, sizes: false },
    { kind: 'cfd', symbol: 'GBPUSD', description: 'British Pound vs US Dollar', digits: 5, tick: '0.00001', base: 126500, step: 5, spread: 12, sizes: false },
  ],
};
const CLAMP = 500;
const instPath = (account: string, i: MockInstrument): string => `${account}/instruments/${i.kind}/${encodeURIComponent(i.symbol)}`;

interface HistoryEntry { state: string; ts_gateway?: number; ts_event?: number }
interface MockOrder extends Json {
  command_id: string; path: string; state: string; price: string | null; side: string;
  fills: Json[]; filled_quantity: string; avg_px: string | null; trigger_price: string | null; commands: Json[]; reason: string | null; unknown_reason: string | null; late: boolean; history: HistoryEntry[];
}

export interface MockOptions { port?: number; staticDir?: string; quoteIntervalMs?: number; stepDelayMs?: number }

const nowNs = (): number => Date.now() * 1e6;

/** Exact decimal helpers on non-negative decimal strings (BigInt on a common scale; no float math). */
function scaled(a: string, b: string): [bigint, bigint, number] {
  const fa = a.split('.')[1] ?? '', fb = b.split('.')[1] ?? '';
  const scale = Math.max(fa.length, fb.length);
  const to = (t: string): bigint => { const [i, f = ''] = t.split('.'); return BigInt(i! + f.padEnd(scale, '0')); };
  return [to(a), to(b), scale];
}
function fromScaled(v: bigint, scale: number): string {
  const neg = v < 0n; const t = (neg ? -v : v).toString().padStart(scale + 1, '0');
  const i = t.slice(0, t.length - scale), f = t.slice(t.length - scale).replace(/0+$/, '');
  return `${neg ? '-' : ''}${i}${f ? '.' + f : ''}`;
}
export const decAdd = (a: string, b: string): string => { const [x, y, s] = scaled(a, b); return fromScaled(x + y, s); };
export const decSub = (a: string, b: string): string => { const [x, y, s] = scaled(a, b); return fromScaled(x - y, s); };
export const decGte = (a: string, b: string): boolean => { const [x, y] = scaled(a, b); return x >= y; };
/** Half of a whole-number quantity, at least 1. */
const half = (q: string): string => { const h = BigInt(q.split('.')[0]!) / 2n; return String(h < 1n ? 1n : h); };

export class MockGateway {
  server: http.Server;
  private wssOrders = new WebSocketServer({ noServer: true, handleProtocols: (p) => (p.has('tickbrew.v1') ? 'tickbrew.v1' : false) });
  private wssQuotes = new WebSocketServer({ noServer: true, handleProtocols: (p) => (p.has('tickbrew.v1') ? 'tickbrew.v1' : false) });
  scenario: Scenario = 'fill';
  postDelayMs = 0;
  stepDelayMs: number;
  // Accounts can be renamed through /__mock/rename, so they are per-instance state restored by reset().
  private accounts: MockAccount[] = [...INITIAL_ACCOUNTS];
  private owners: Record<string, string> = { ...INITIAL_OWNERS };
  private instruments: Record<string, MockInstrument[]> = { ...INITIAL_INSTRUMENTS };
  private orders = new Map<string, MockOrder>();
  private byKey = new Map<string, string>();
  grants = new Map<string, Set<string>>(); // account name -> users with read
  submitLog: Json[] = [];
  private orderWatchers = new Set<{ ws: WebSocket; user: string; account: string }>();
  private quoteSockets = new Set<{ ws: WebSocket; user: string; account: string; inst: MockInstrument; path: string }>();
  private seq = 0;
  private bids = new Map<string, number>(); // instrument name -> bid, in units of 10^-digits
  private quoteTimer: NodeJS.Timeout | null = null;
  private timers = new Set<NodeJS.Timeout>();
  lastUpgradeProtocols: string[] = [];
  lastUpgradeUrl = '';

  private opts: MockOptions;
  constructor(opts: MockOptions = {}) {
    this.opts = opts;
    this.stepDelayMs = opts.stepDelayMs ?? 250;
    this.server = http.createServer((req, res) => { void this.handle(req, res); });
    this.server.on('upgrade', (req, socket, head) => this.upgrade(req, socket, head));
  }

  async listen(): Promise<number> {
    await new Promise<void>((r) => this.server.listen(this.opts.port ?? 0, '127.0.0.1', r));
    this.quoteTimer = setInterval(() => this.tickQuote(), this.opts.quoteIntervalMs ?? 250);
    return (this.server.address() as { port: number }).port;
  }

  async close(): Promise<void> {
    if (this.quoteTimer) clearInterval(this.quoteTimer);
    for (const t of this.timers) clearTimeout(t);
    for (const c of [...this.wssOrders.clients, ...this.wssQuotes.clients]) c.terminate();
    await new Promise<void>((r) => this.server.close(() => r()));
  }

  reset(): void {
    this.accounts = [...INITIAL_ACCOUNTS]; this.owners = { ...INITIAL_OWNERS }; this.instruments = { ...INITIAL_INSTRUMENTS };
    this.bids.clear();
    this.orders.clear(); this.byKey.clear(); this.submitLog = []; this.grants.clear();
    this.scenario = 'fill'; this.postDelayMs = 0; this.seq = 0; this.stepDelayMs = this.opts.stepDelayMs ?? 250;
    for (const t of this.timers) clearTimeout(t);
    this.timers.clear();
  }

  // ---- quotes ----
  private tickQuote(): void {
    // deterministic-ish walk: triangle wave around the base price, +-step per tick, clamped to +-CLAMP units
    const t = Math.floor(Date.now() / 250);
    const phase = t % 80;
    const sign = phase < 40 ? 1 : -1;
    for (const a of this.accounts) {
      for (const i of this.instruments[a.path]!) {
        const p = instPath(a.path, i);
        this.bids.set(p, Math.max(i.base - CLAMP, Math.min(i.base + CLAMP, (this.bids.get(p) ?? i.base) + sign * i.step)));
      }
    }
    for (const s of this.quoteSockets) if (s.ws.readyState === 1) s.ws.send(JSON.stringify({ type: 'quote', ...this.quote(s.inst, s.path) }));
  }
  private fmt(units: number, digits: number): string {
    const d = 10 ** digits;
    return `${Math.floor(units / d)}.${String(units % d).padStart(digits, '0')}`;
  }
  private quote(i: MockInstrument, path: string): Json {
    const bid = this.bids.get(path) ?? i.base;
    const ts = nowNs();
    return {
      path, bid: this.fmt(bid, i.digits), ask: this.fmt(bid + i.spread, i.digits),
      ...(i.sizes ? { bid_size: '10', ask_size: '10' } : {}), ts_event: ts, ts_init: ts,
    };
  }

  // ---- auth / rights ----
  private userFromToken(token: string | undefined): string | null {
    return token && TOKENS[token] ? TOKENS[token]! : null;
  }
  private canRead(user: string, account: string): boolean {
    return this.owners[account] === user || (this.grants.get(account)?.has(user) ?? false);
  }
  private canExec(user: string, account: string): boolean { return this.owners[account] === user; }

  // ---- http ----
  private send(res: http.ServerResponse, status: number, body: unknown): void {
    res.writeHead(status, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(body));
  }
  private err(res: http.ServerResponse, status: number, code: string, message: string): void {
    this.send(res, status, { error: { code, message } });
  }
  private async readBody(req: http.IncomingMessage): Promise<Json> {
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(c as Buffer);
    const s = Buffer.concat(chunks).toString('utf8');
    return s ? (JSON.parse(s) as Json) : {};
  }

  private async handle(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://x');
    const p = url.pathname;
    try {
      if (p.startsWith('/__mock/')) return await this.control(p, req, res);
      if (p.startsWith('/v1/')) return await this.api(p, req, res);
      return this.serveStatic(p, res);
    } catch (e) {
      this.err(res, 400, 'invalid', e instanceof Error ? e.message : String(e));
    }
  }

  private serveStatic(p: string, res: http.ServerResponse): void {
    const dir = this.opts.staticDir;
    if (!dir) { res.writeHead(404); res.end(); return; }
    let rel = p === '/' ? '/index.html' : p;
    const base = path.resolve(dir);
    const file = path.resolve(base, '.' + path.normalize(rel));
    if (file !== base && !file.startsWith(base + path.sep)) { res.writeHead(403); res.end(); return; }
    if (!fs.existsSync(file) || fs.statSync(file).isDirectory()) { res.writeHead(404); res.end(); return; }
    const ext = path.extname(file);
    const types: Record<string, string> = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml', '.json': 'application/json' };
    res.writeHead(200, { 'Content-Type': types[ext] ?? 'application/octet-stream' });
    fs.createReadStream(file).pipe(res);
  }

  private async api(p: string, req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const auth = req.headers['authorization'];
    const token = auth?.startsWith('Bearer ') ? auth.slice(7) : undefined;
    const user = this.userFromToken(token);
    if (!user) return this.err(res, 401, 'unauthenticated', 'missing or unknown token');
    if (p === '/v1/whoami') return this.send(res, 200, { user });
    const m = /^\/v1\/ns\/(.*)$/.exec(p);
    if (!m) return this.err(res, 404, 'not_found', 'no such path');
    if (m[1]!.endsWith('/')) return this.err(res, 400, 'invalid', 'a trailing slash is not accepted'); // only adapter:/ tolerates one
    if (new URL(req.url ?? '/', 'http://x').searchParams.has('token')) return this.err(res, 400, 'invalid', 'a ?token= query parameter is not accepted');
    const ns = '/' + m[1]!;
    const method = req.method ?? 'GET';

    if (ns === '/search' && method === 'GET') return this.searchOp(user, new URL(req.url ?? '/', 'http://x').searchParams, res);
    const target = this.target(ns);
    if (!target) return this.err(res, 404, 'not_found', 'no such path');
    const { account, rest } = target;
    // Authorization decides on the name alone: an unknown account is 403 like another user's.
    if (method === 'GET' && !this.canRead(user, account)) return this.err(res, 403, 'forbidden', 'no read right');
    if (method === 'POST' && !this.canExec(user, account)) return this.err(res, 403, 'forbidden', 'no execute right');
    if (method === 'GET') {
      if (rest === '') {
        const a = accountOf(account);
        const grants = this.owners[account] === user
          ? [...(this.grants.get(account) ?? [])].map((u) => ({ user: u, rights: ['read'] })) : undefined;
        return this.send(res, 200, {
          path: account, adapter: a.adapter, broker: a.broker, environment: a.environment, account: a.number, owner: this.owners[account],
          oms: 'netting', currency: 'USD', ...(grants ? { grants } : {}),
        });
      }
      if (rest === '/orders') return this.send(res, 200, { orders: this.ordersOf(account) });
      if (rest === '/instruments') return this.send(res, 200, { instruments: this.instruments[account]!.map((i) => this.entry(account, i)) });
      const im = this.instrumentOf(account, rest);
      if (im) return this.send(res, 200, im.quotes ? this.quote(im.inst, im.path) : this.entry(account, im.inst));
      return this.err(res, 404, 'not_found', 'no such path');
    }
    if (method === 'POST') {
      const body = await this.readBody(req);
      if (rest === '') return this.accountOp(account, body, res);
      if (rest === '/orders') return this.submit(account, body, res, req);
    }
    return this.err(res, 404, 'not_found', 'no such path');
  }

  /** Split the HTTP form of a name into the account's canonical name and the rest; segments stay as received. */
  private target(ns: string): { account: string; rest: string } | null {
    const m = /^\/adapter\/([^/?]+)\/([^/?]+)\/([^/?]+)\/([^/?]+)(\/[^?]*)?$/.exec(ns);
    return m ? { account: `adapter:/${m[1]}/${m[2]}/${m[3]}/${m[4]}`, rest: m[5] ?? '' } : null;
  }

  private instrumentOf(account: string, rest: string): { inst: MockInstrument; path: string; quotes: boolean } | null {
    const m = /^\/instruments\/([^/]+)\/([^/]+)(\/quotes)?$/.exec(rest);
    if (!m) return null;
    const inst = this.instruments[account]?.find((i) => i.kind === m[1] && encodeURIComponent(i.symbol) === m[2]);
    return inst ? { inst, path: instPath(account, inst), quotes: m[3] !== undefined } : null;
  }

  private entry(account: string, i: MockInstrument): Json {
    return {
      path: instPath(account, i), symbol: i.symbol, kind: i.kind, description: i.description, quote_currency: 'USD',
      price_precision: i.digits, tick_size: i.tick, size_increment: '1',
    };
  }

  private searchOp(user: string, q: URLSearchParams, res: http.ServerResponse): void {
    const kind = q.get('kind');
    if (kind !== null && kind !== 'account' && kind !== 'instrument') return this.err(res, 400, 'invalid', 'kind must be account or instrument');
    const limitText = q.get('limit');
    const limit = limitText === null ? 50 : /^\d+$/.test(limitText) ? Number(limitText) : NaN;
    if (!Number.isInteger(limit) || limit < 1 || limit > 200) return this.err(res, 400, 'invalid', 'limit must be 1-200');
    const text = (q.get('q') ?? '').toLowerCase();
    interface Item { path: string; kind: string; title: string; last: string; a: MockAccount; ikind?: string }
    const items: Item[] = [];
    for (const a of this.accounts) {
      if (!this.canRead(user, a.path)) continue;
      if (kind !== 'instrument') items.push({ path: a.path, kind: 'account', title: a.number, last: a.number, a });
      if (kind !== 'account') {
        for (const i of this.instruments[a.path]!) {
          items.push({ path: instPath(a.path, i), kind: 'instrument', title: `${i.symbol} — ${i.description}`, last: i.symbol, a, ikind: i.kind });
        }
      }
    }
    const rank = (it: Item): number => {
      if (text === '') return 0;
      const names = [it.last.toLowerCase(), it.title.toLowerCase()];
      if (names.some((n) => n === text)) return 0;
      if (names.some((n) => n.startsWith(text))) return 1;
      return names.some((n) => n.includes(text)) ? 2 : 3;
    };
    const matched = items
      .filter((it) => (q.get('adapter') === null || it.a.adapter === q.get('adapter'))
        && (q.get('environment') === null || it.a.environment === q.get('environment'))
        && (q.get('instrument_kind') === null || it.ikind === q.get('instrument_kind'))
        && rank(it) < 3)
      .sort((x, y) => rank(x) - rank(y) || (x.path < y.path ? -1 : x.path > y.path ? 1 : 0));
    const results = matched.slice(0, limit).map((it) => ({
      path: it.path, kind: it.kind, title: it.title, adapter: it.a.adapter, broker: it.a.broker, environment: it.a.environment,
    }));
    this.send(res, 200, { results, truncated: matched.length > limit });
  }

  private accountOp(account: string, body: Json, res: http.ServerResponse): void {
    if (body['op'] === 'grant') {
      const rights = body['rights'] as string[];
      if (!Array.isArray(rights) || rights.length === 0 || !rights.every((r) => r === 'read')) return this.err(res, 400, 'grant_not_supported', 'only read can be granted');
      this.revokeOrGrant(account, String(body['user']), true);
      return this.send(res, 200, this.grantsOf(account));
    }
    if (body['op'] === 'revoke') { this.revokeOrGrant(account, String(body['user']), false); return this.send(res, 200, this.grantsOf(account)); }
    this.err(res, 400, 'invalid', 'unknown op');
  }

  private grantsOf(account: string): Json {
    return { path: account, grants: [...(this.grants.get(account) ?? [])].map((u) => ({ user: u, rights: ['read'] })) };
  }

  revokeOrGrant(account: string, user: string, grant: boolean): void {
    const set = this.grants.get(account) ?? new Set<string>();
    if (grant) { set.add(user); this.grants.set(account, set); return; }
    set.delete(user);
    for (const w of [...this.orderWatchers]) {
      if (w.account === account && w.user === user) {
        w.ws.send(JSON.stringify({ type: 'closed', reason: 'grant_revoked' }));
        w.ws.close(4403, 'grant_revoked');
        this.orderWatchers.delete(w);
      }
    }
    for (const s of [...this.quoteSockets]) {
      if (s.account === account && s.user === user) {
        s.ws.send(JSON.stringify({ type: 'closed', reason: 'grant_revoked' }));
        s.ws.close(4403, 'grant_revoked');
        this.quoteSockets.delete(s);
      }
    }
  }

  /** The account's name changes: its watches close with `closed/renamed` + 4410, its orders are not carried over. */
  rename(from: string, to: string): void {
    const acc = this.accounts.find((a) => a.path === from);
    if (!acc || this.accounts.some((a) => a.path === to)) return;
    const moved = accountOf(to);
    this.accounts = this.accounts.map((a) => (a === acc ? moved : a));
    this.owners[to] = this.owners[from]!; delete this.owners[from];
    this.instruments[to] = this.instruments[from]!; delete this.instruments[from];
    const g = this.grants.get(from);
    if (g) { this.grants.set(to, g); this.grants.delete(from); }
    const msg = JSON.stringify({ type: 'closed', reason: 'renamed', path: to });
    for (const w of [...this.orderWatchers]) if (w.account === from) { w.ws.send(msg); w.ws.close(4410, 'renamed'); this.orderWatchers.delete(w); }
    for (const q of [...this.quoteSockets]) if (q.account === from) { q.ws.send(msg); q.ws.close(4410, 'renamed'); this.quoteSockets.delete(q); }
  }

  private ordersOf(account: string): MockOrder[] {
    return [...this.orders.values()].filter((o) => o.path === account);
  }

  /** postDelayMs models request latency: the Gateway sees the command only after the delay. */
  private submit(account: string, body: Json, res: http.ServerResponse, req: http.IncomingMessage): void {
    if (this.postDelayMs > 0) this.later(this.postDelayMs, () => this.doSubmit(account, body, res, req));
    else this.doSubmit(account, body, res, req);
  }

  private doSubmit(account: string, body: Json, res: http.ServerResponse, req: http.IncomingMessage): void {
    this.submitLog.push({ ...body, account, authorization: req.headers['authorization'] });
    if (body['op'] !== 'submit') return this.err(res, 400, 'invalid', 'op must be submit');
    const cid = body['command_id'];
    if (typeof cid !== 'string' || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(cid)) return this.err(res, 400, 'invalid', 'command_id must be a uuid');
    const dec = /^\d+(\.\d+)?$/;
    if (typeof body['price'] !== 'string' || !dec.test(body['price'])) return this.err(res, 400, 'invalid', 'price must be a decimal string');
    if (typeof body['quantity'] !== 'string' || !dec.test(body['quantity'])) return this.err(res, 400, 'invalid', 'quantity must be a decimal string');
    if (body['side'] !== 'buy' && body['side'] !== 'sell') return this.err(res, 400, 'invalid', 'side must be buy or sell');
    if ('symbol' in body) return this.err(res, 400, 'invalid', 'a v1 "symbol" is not accepted; name the "instrument" as <kind>/<symbol>');
    if (!this.instruments[account]?.some((i) => `${i.kind}/${encodeURIComponent(i.symbol)}` === body['instrument'])) return this.err(res, 400, 'invalid', 'instrument is not traded by this account');
    if (account === CTRADER) return this.err(res, 400, 'invalid', 'mock: trading is disabled for this account');
    if (body['order_type'] !== 'limit') return this.err(res, 400, 'invalid', 'order_type must be limit');
    // SYN: tick_size 0.25, size_increment 1 (the development configuration of the real Gateway).
    // Trailing zeros beyond the precision are fine (99.750, 1.0); other digits beyond it are off the grid.
    const scaled = (v: string, decimals: number): number => {
      const m = /^(\d+)(?:\.(\d+))?$/.exec(v);
      if (!m) return NaN;
      const frac = m[2] ?? '';
      if (/[1-9]/.test(frac.slice(decimals))) return NaN;
      return parseInt(m[1]! + frac.slice(0, decimals).padEnd(decimals, '0'), 10);
    };
    const qty = scaled(body['quantity'], 0);
    if (!(qty > 0)) return this.err(res, 400, 'invalid', "quantity must be a positive multiple of SYN's size_increment 1");
    const cents = scaled(body['price'], 2);
    if (!(cents > 0) || cents % 25 !== 0) return this.err(res, 400, 'invalid', "price must be a positive multiple of SYN's tick_size 0.25");
    const key = cid.toLowerCase();
    const existing = this.byKey.get(key);
    if (existing) {
      const prev = this.orders.get(existing)!;
      // idempotency is scoped to the account; a collision on another account leaks nothing and is not forwarded
      if (prev.path !== account) return this.err(res, 409, 'conflict', 'command_id already used');
      return this.send(res, 200, { order: prev });
    }
    if (this.scenario === 'post_failure') { req.socket.destroy(); return; }
    const o: MockOrder = {
      command_id: cid, path: account, symbol: 'SYN', side: body['side'], order_type: 'limit', quantity: body['quantity'],
      price: body['price'], trigger_price: null, state: 'forwarded', client_order_id: null, venue_order_id: null, fills: [], filled_quantity: '0', avg_px: null, commands: [], reason: null, unknown_reason: null, late: false,
      history: [{ state: 'forwarded', ts_gateway: nowNs() }],
    };
    this.orders.set(key, o); this.byKey.set(key, key);
    this.broadcast(o);
    res.writeHead(202, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ order: o }));
    this.script(o);
  }

  private later(ms: number, fn: () => void): void {
    const t = setTimeout(() => { this.timers.delete(t); fn(); }, ms);
    this.timers.add(t);
  }

  /** Move an order to a new state and push it to watchers. */
  advance(o: MockOrder, state: string, extra: Partial<MockOrder> = {}, late = false): void {
    o.state = state;
    Object.assign(o, extra);
    if (late) o.late = true;
    o.history.push(state === 'unknown' || state === 'refused' || state === 'received'
      ? { state, ts_gateway: nowNs() } : { state, ts_event: nowNs() });
    if (state === 'received' && !o.client_order_id) o.client_order_id = `O-20261209-${String(++this.seq).padStart(6, '0')}`;
    this.broadcast(o);
  }

  private broadcast(o: MockOrder): void {
    const msg = JSON.stringify({ type: 'order_update', order: o });
    for (const w of this.orderWatchers) if (w.account === o.path && w.ws.readyState === 1) w.ws.send(msg);
  }

  /** Append a fill of `qty` at the order price and move to partially_filled or filled by the totals. */
  fillOf(o: MockOrder, qty: string): void {
    const total = decAdd(o.filled_quantity, qty);
    const fills = [...o.fills, { price: o.price, quantity: qty, ts_event: nowNs(), trade_id: `SIM1-1-${o.fills.length + 1}`, position_id: 'SYN.SIM1-TICKBREW-001' }];
    this.advance(o, decGte(total, String(o.quantity)) ? 'filled' : 'partially_filled', { fills, filled_quantity: total, avg_px: o.price });
  }

  private script(o: MockOrder): void {
    const d = this.stepDelayMs;
    switch (this.scenario) {
      case 'fill':
        this.later(d, () => this.advance(o, 'received'));
        this.later(2 * d, () => this.advance(o, 'submitted'));
        this.later(3 * d, () => this.advance(o, 'accepted', { venue_order_id: 'SIM1-1' }));
        this.later(4 * d, () => this.fillOf(o, String(o.quantity)));
        break;
      case 'partial': // the order becomes 10 lots; a fill of 5, then the other 5
        this.later(d, () => this.advance(o, 'received', { quantity: '10' }));
        this.later(2 * d, () => this.advance(o, 'submitted'));
        this.later(3 * d, () => this.advance(o, 'accepted', { venue_order_id: 'SIM1-1' }));
        this.later(4 * d, () => this.fillOf(o, half(String(o.quantity))));
        this.later(6 * d, () => this.fillOf(o, decSub(String(o.quantity), half(String(o.quantity)))));
        break;
      case 'denied':
        this.later(d, () => this.advance(o, 'received'));
        this.later(2 * d, () => this.advance(o, 'denied', { reason: 'CUM_NOTIONAL_EXCEEDS_MAX_NOTIONAL: mock risk limit' }));
        break;
      case 'rejected':
        this.later(d, () => this.advance(o, 'received'));
        this.later(2 * d, () => this.advance(o, 'submitted'));
        this.later(3 * d, () => this.advance(o, 'rejected', { reason: 'venue: price outside band' }));
        break;
      case 'unknown':
        this.later(d, () => this.advance(o, 'unknown', { unknown_reason: 'engine_link_lost' }));
        break;
      case 'manual':
      case 'post_failure':
        break;
    }
  }

  // ---- control ----
  private async control(p: string, req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const body = req.method === 'POST' ? await this.readBody(req) : {};
    switch (p) {
      case '/__mock/reset': this.reset(); return this.send(res, 200, {});
      case '/__mock/scenario':
        this.scenario = body['name'] as Scenario;
        if (typeof body['postDelayMs'] === 'number') this.postDelayMs = body['postDelayMs'];
        if (typeof body['stepDelayMs'] === 'number') this.stepDelayMs = body['stepDelayMs'];
        return this.send(res, 200, {});
      case '/__mock/advance': { // {state, command_id?, late?, fills?, filled_quantity?, order_type?, price?, trigger_price?, quantity?, reason?, unknown_reason?}
        const all = [...this.orders.values()];
        const o = body['command_id'] ? this.orders.get(String(body['command_id']).toLowerCase()) : all[all.length - 1];
        if (!o) return this.err(res, 404, 'not_found', 'no order');
        const extra: Partial<MockOrder> = {};
        for (const k of ['order_type', 'price', 'trigger_price', 'quantity'] as const) {
          if (typeof body[k] === 'string' || ((k === 'price' || k === 'trigger_price') && body[k] === null)) extra[k] = body[k] as never;
        }
        const price = 'price' in extra ? extra.price ?? null : o.price;
        if (Array.isArray(body['fills'])) extra.fills = body['fills'] as Json[];
        else if (body['state'] === 'filled' || body['state'] === 'partially_filled') {
          extra.fills = [...o.fills, { price, quantity: '1', ts_event: nowNs(), trade_id: `SIM1-1-${o.fills.length + 1}`, position_id: 'SYN.SIM1-TICKBREW-001' }];
        }
        if (typeof body['filled_quantity'] === 'string') extra.filled_quantity = body['filled_quantity'];
        else if (extra.fills) extra.filled_quantity = extra.fills.reduce((a, f) => decAdd(a, String(f['quantity'])), '0');
        if (body['reason']) extra.reason = String(body['reason']);
        if (body['unknown_reason']) extra.unknown_reason = String(body['unknown_reason']);
        this.advance(o, String(body['state']), extra, body['late'] === true);
        return this.send(res, 200, { order: o });
      }
      case '/__mock/revoke': this.revokeOrGrant(String(body['account']), String(body['user']), false); return this.send(res, 200, {});
      case '/__mock/rename': this.rename(String(body['account']), String(body['to'])); return this.send(res, 200, {});
      case '/__mock/requests': return this.send(res, 200, { submits: this.submitLog, upgrade: { protocols: this.lastUpgradeProtocols, url: this.lastUpgradeUrl } });
      case '/__mock/orders': return this.send(res, 200, { orders: [...this.orders.values()] });
    }
    this.err(res, 404, 'not_found', 'no such control');
  }

  // ---- websocket ----
  private upgrade(req: http.IncomingMessage, socket: import('node:stream').Duplex, head: Buffer): void {
    const protos = String(req.headers['sec-websocket-protocol'] ?? '').split(',').map((s) => s.trim()).filter(Boolean);
    this.lastUpgradeProtocols = protos; this.lastUpgradeUrl = req.url ?? '';
    const url = new URL(req.url ?? '/', 'http://x');
    const bearer = protos.find((s) => s.startsWith('bearer.'));
    const user = this.userFromToken(bearer?.slice(7));
    const reject = (code: number): void => { socket.write(`HTTP/1.1 ${code} X\r\nConnection: close\r\n\r\n`); socket.destroy(); };
    if (!user || url.searchParams.has('token')) return reject(401);
    if (!protos.includes('tickbrew.v1')) return reject(400);
    const m = /^\/v1\/ns\/(.*)$/.exec(url.pathname);
    if (!m) return reject(404);
    const target = this.target('/' + m[1]!);
    if (!target) return reject(404);
    const { account, rest } = target;
    if (!this.canRead(user, account)) return reject(403); // unknown accounts too: nobody owns them
    if (rest === '/orders') {
      this.wssOrders.handleUpgrade(req, socket, head, (ws) => {
        ws.send(JSON.stringify({ type: 'snapshot', orders: this.ordersOf(account) }));
        const w = { ws, user, account };
        this.orderWatchers.add(w);
        ws.on('close', () => this.orderWatchers.delete(w));
      });
      return;
    }
    const im = this.instrumentOf(account, rest);
    if (im?.quotes) {
      this.wssQuotes.handleUpgrade(req, socket, head, (ws) => {
        const s = { ws, user, account, inst: im.inst, path: im.path };
        this.quoteSockets.add(s);
        ws.send(JSON.stringify({ type: 'quote', ...this.quote(im.inst, im.path) }));
        ws.on('close', () => this.quoteSockets.delete(s));
      });
      return;
    }
    reject(404);
  }
}
