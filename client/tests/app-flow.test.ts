import { afterEach, describe, expect, it, vi } from 'vitest';
import { App } from '../src/app.ts';
import type { ChartPort, FillMarker, OrderLine } from '../src/chart/port.ts';

afterEach(() => vi.unstubAllGlobals());

// A tiny DOM with just what App touches (no DOM library in this project).
class El {
  hidden = false;
  textContent = '';
  className = '';
  style: Record<string, string> = {};
  dataset: Record<string, string> = {};
  options: El[] = [];
  private tbody: El | null = null;
  private _value = '';
  private attrs: Record<string, string> = {};
  private listeners = new Map<string, Array<(e: unknown) => void>>();
  set innerHTML(_v: string) { this.options = []; }
  get innerHTML(): string { return this.options.map((o) => o.textContent).join('|'); }
  get value(): string { return this._value !== '' ? this._value : this.options.length > 0 ? this.options[0]!.value : ''; }
  set value(v: string) { this._value = v; }
  appendChild(c: El): El { this.options.push(c); return c; }
  append(...c: El[]): void { this.options.push(...c); }
  setAttribute(k: string, v: string): void { this.attrs[k] = v; }
  addEventListener(type: string, fn: (e: unknown) => void): void { this.listeners.set(type, [...(this.listeners.get(type) ?? []), fn]); }
  fire(type: string, ev: unknown = {}): void { for (const fn of this.listeners.get(type) ?? []) fn(ev); }
  contains(): boolean { return false; }
  querySelector(sel: string): El | null {
    if (sel === 'tbody') return (this.tbody ??= new El());
    if (sel === 'li[data-path]') return this.options.find((o) => o.dataset['path']) ?? null;
    return null;
  }
}

const A = 'adapter:/cTrader/Fusion%20Markets/demo/100';
const B = 'adapter:/cTrader/Fusion%20Markets/demo/200';
const OTHER = 'adapter:/cTrader/Another/demo/1';
const acct = (path: string) => { const [adapter, broker, environment, number] = path.slice('adapter:/'.length).split('/'); return { path, kind: 'account', title: number, adapter, broker, environment }; };
const inst = (account: string, symbol: string) => ({ path: `${account}/instruments/cfd/${symbol}`, symbol, kind: 'cfd', tick_size: '0.01' });
const sres = (account: string, symbol: string) => ({ path: `${account}/instruments/cfd/${symbol}`, kind: 'instrument', title: `${symbol} — x`, adapter: 'cTrader', broker: 'b', environment: 'demo' });
const order = (account: string, symbol: string, id: string) => ({ command_id: id, path: account, symbol, side: 'buy', order_type: 'limit', quantity: '1', price: '1.08', state: 'accepted', history: [{ state: 'accepted', ts_event: 1 }] });
const tick = (ms = 0) => new Promise((r) => setTimeout(r, ms));
const http = (p: string) => p.replace(/^adapter:/, 'adapter');

class Sock {
  onmessage: ((e: { data: string }) => void) | null = null;
  onclose: ((e: { code: number; reason: string }) => void) | null = null;
  close = vi.fn();
  url: string;
  protocols: string[];
  constructor(url: string, protocols: string[]) { this.url = url; this.protocols = protocols; socks.push(this); }
  say(m: object): void { this.onmessage?.({ data: JSON.stringify(m) }); }
  end(code: number): void { this.onclose?.({ code, reason: '' }); }
}
let socks: Sock[] = [];

interface World {
  accounts: object[];
  instruments: Record<string, object[]>;
  searchInstrument: (query: URLSearchParams) => { results: object[]; truncated: boolean };
  instrumentsGate?: Promise<void>;
  requests: string[];
}

function setup(world: Partial<World> = {}) {
  socks = [];
  const w: World = {
    accounts: [acct(A)], instruments: { [A]: [inst(A, 'EURUSD'), inst(A, 'GBPUSD')] },
    searchInstrument: () => ({ results: [], truncated: false }), requests: [], ...world,
  };
  const els = new Map<string, El>();
  for (const id of ['server-url', 'user', 'account', 'conn', 'banner', 'menu', 'orders', 'chart', 'symbol', 'symbol-results', 'quote-symbol', 'quote-bid', 'quote-bid-size', 'quote-ask', 'quote-ask-size']) els.set(id, new El());
  els.get('user')!.value = 'dev-alice';
  vi.stubGlobal('document', { getElementById: (id: string) => els.get(id), createElement: () => new El(), addEventListener: () => {}, documentElement: { dataset: {} } });
  vi.stubGlobal('location', { search: '', origin: 'http://h:1' });
  vi.stubGlobal('window', { location: { origin: 'http://h:1' } });
  vi.stubGlobal('WebSocket', Sock);
  const json = (b: unknown) => ({ ok: true, status: 200, json: async () => b });
  vi.stubGlobal('fetch', async (url: string) => {
    w.requests.push(url);
    const u = new URL(url);
    const p = decodeURIComponent(u.pathname.replace('/v1/ns/', ''));
    if (p === 'search') {
      if (u.searchParams.get('kind') === 'account') return json({ results: w.accounts });
      return json(w.searchInstrument(u.searchParams));
    }
    for (const [account, list] of Object.entries(w.instruments)) {
      const base = http(decodeURIComponent(account));
      const raw = u.pathname.replace('/v1/ns/', '');
      if (raw === `${http(account)}/instruments`) { await w.instrumentsGate; return json({ instruments: list }); }
      if (raw.startsWith(`${http(account)}/instruments/`)) {
        if (raw.endsWith('/quotes')) return { ok: false, status: 404, json: async () => ({}) };
        return json(list.find((i) => `${http(account)}/instruments/cfd/${(i as { symbol: string }).symbol}` === raw) ?? {});
      }
      void base;
    }
    return { ok: false, status: 404, json: async () => ({}) };
  });
  const lines: OrderLine[][] = [];
  const markers: FillMarker[][] = [];
  const chart = {
    mount() {}, onThemeChanged() {}, onContextMenuPrice() {}, setCandles() {}, updateQuote() {},
    setOrderLines: (l: OrderLine[]) => lines.push(l), setFillMarkers: (m: FillMarker[]) => markers.push(m),
  } as unknown as ChartPort;
  const app = new App(chart);
  app.start();
  const last = <T,>(a: T[][]): T[] => a[a.length - 1] ?? [];
  const sock = (suffix: string): Sock[] => socks.filter((s) => s.url.endsWith(suffix));
  const quoteSocks = (): string[] => socks.filter((s) => s.url.endsWith('/quotes')).map((s) => s.url.replace(/^.*instruments\/cfd\//, '').replace('/quotes', ''));
  return { els, w, lines: () => last(lines), markers: () => last(markers), sock, quoteSocks, app };
}

describe('a renamed account is followed, not shown as a revocation', () => {
  it('re-selects the account under its new name and re-opens its watches (message + 4410 on both watches)', async () => {
    const t = setup();
    await tick(5);
    expect(t.els.get('account')!.value).toBe(A);
    expect(t.quoteSocks()).toEqual(['EURUSD']);
    const orders = t.sock('/orders')[0]!, quotes = t.sock('/quotes')[0]!;
    t.w.accounts = [acct(B)];
    t.w.instruments = { [B]: [inst(B, 'GBPUSD'), inst(B, 'EURUSD')] };
    orders.say({ type: 'closed', reason: 'renamed', path: B });
    orders.end(4410);
    quotes.say({ type: 'closed', reason: 'renamed', path: B });
    quotes.end(4410);
    await tick(5);
    expect(t.els.get('account')!.value).toBe(B);
    expect(t.els.get('banner')!.textContent).not.toMatch(/revoked|disconnected/);
    expect(t.els.get('conn')!.textContent).toBe('connected');
    expect(t.sock('/orders').map((s) => s.url)).toEqual([`ws://h:1/v1/ns/${http(A)}/orders`, `ws://h:1/v1/ns/${http(B)}/orders`]);
    expect(t.sock('/quotes').map((s) => s.url.includes(http(B)))).toEqual([false, true]); // one new quote watch, on the new name
    expect(t.els.get('quote-symbol')!.textContent).toBe('GBPUSD');
  });

  it('with only the 4410 code (no message) it re-lists the accounts and follows to the listed one', async () => {
    const t = setup();
    await tick(5);
    t.w.accounts = [acct(B)];
    t.w.instruments = { [B]: [inst(B, 'EURUSD')] };
    t.sock('/orders')[0]!.end(4410);
    await tick(5);
    expect(t.els.get('account')!.value).toBe(B);
    expect(t.els.get('banner')!.textContent).not.toMatch(/revoked|disconnected/);
    expect(t.sock('/orders')).toHaveLength(2);
  });

  it('a grant revocation is still a revocation', async () => {
    const t = setup();
    await tick(5);
    t.sock('/orders')[0]!.say({ type: 'closed', reason: 'grant_revoked' });
    t.sock('/orders')[0]!.end(4403);
    expect(t.els.get('banner')!.textContent).toContain('revoked');
  });
});

describe('chart overlays follow the charted instrument', () => {
  it('draws no order line before an instrument is charted, then only the charted instrument\'s', async () => {
    let open!: () => void;
    const t = setup({ instrumentsGate: new Promise<void>((r) => { open = r; }) });
    await tick(5);
    const snap = { type: 'snapshot', orders: [order(A, 'EURUSD', 'e1'), order(A, 'GBPUSD', 'g1')] };
    t.sock('/orders')[0]!.say(snap); // the orders snapshot beats the instrument list
    expect(t.lines()).toEqual([]);
    open();
    await tick(5);
    expect(t.lines().map((l) => l.id)).toEqual(['e1']);
  });

  it('re-renders on an instrument switch', async () => {
    const t = setup({ searchInstrument: () => ({ results: [sres(A, 'GBPUSD')], truncated: false }) });
    await tick(5);
    t.sock('/orders')[0]!.say({ type: 'snapshot', orders: [order(A, 'EURUSD', 'e1'), order(A, 'GBPUSD', 'g1')] });
    expect(t.lines().map((l) => l.id)).toEqual(['e1']);
    t.els.get('symbol')!.value = 'gbp';
    t.els.get('symbol')!.fire('input');
    await tick(250);
    t.els.get('symbol')!.fire('keydown', { key: 'Enter' });
    await tick(5);
    expect(t.els.get('quote-symbol')!.textContent).toBe('GBPUSD');
    expect(t.lines().map((l) => l.id)).toEqual(['g1']);
  });
});

describe('the selected account\'s instruments are not crowded out by other accounts', () => {
  it('charts the first instrument the account announces, even when search is full of another account\'s', async () => {
    const t = setup({
      instruments: { [B]: [inst(B, 'XAUUSD'), inst(B, 'EURUSD')] }, accounts: [acct(B)],
      searchInstrument: () => ({ results: Array.from({ length: 50 }, (_, i) => sres(OTHER, `S${i}`)), truncated: true }),
    });
    await tick(5);
    expect(t.quoteSocks()).toEqual(['XAUUSD']);
    expect(t.els.get('quote-symbol')!.textContent).toBe('XAUUSD');
  });

  it('asks the search for 200 results and says so when the account\'s matches may be cut off', async () => {
    const t = setup({ searchInstrument: () => ({ results: Array.from({ length: 200 }, (_, i) => sres(OTHER, `S${i}`)), truncated: true }) });
    await tick(5);
    t.els.get('symbol')!.value = 'usd';
    t.els.get('symbol')!.fire('input');
    await tick(250);
    expect(t.w.requests.some((r) => r.includes('kind=instrument&q=usd') && r.includes('limit=200'))).toBe(true);
    const items = t.els.get('symbol-results')!.options;
    expect(items).toHaveLength(1);
    expect(items[0]!.textContent).toMatch(/refine your search/i);
    expect(items[0]!.textContent).not.toBe('No instruments found');
  });

  it('keeps the account\'s own matches and adds a "more results" note when truncated', async () => {
    const t = setup({ searchInstrument: () => ({ results: [sres(A, 'GBPUSD')], truncated: true }) });
    await tick(5);
    t.els.get('symbol')!.value = 'gbp';
    t.els.get('symbol')!.fire('input');
    await tick(250);
    const items = t.els.get('symbol-results')!.options;
    expect(items.map((i) => i.dataset['path'])).toEqual([`${A}/instruments/cfd/GBPUSD`, undefined]);
    expect(items[1]!.textContent).toMatch(/more results/i);
  });
});

describe('the symbol search and the account', () => {
  it('switching account clears the typed text and cancels a pending search', async () => {
    const t = setup({ accounts: [acct(A), acct(B)], instruments: { [A]: [inst(A, 'EURUSD')], [B]: [inst(B, 'XAUUSD')] } });
    await tick(5);
    t.els.get('symbol')!.value = 'gbp';
    t.els.get('symbol')!.fire('input');
    t.els.get('account')!.value = B;
    t.els.get('account')!.fire('change');
    await tick(250);
    expect(t.els.get('symbol')!.value).toBe('');
    expect(t.w.requests.filter((r) => r.includes('kind=instrument&q=gbp'))).toEqual([]);
    expect(t.els.get('symbol-results')!.hidden).toBe(true);
  });

  it('Enter while the typed text has not been searched yet does not pick a stale result', async () => {
    const t = setup({ searchInstrument: () => ({ results: [sres(A, 'GBPUSD')], truncated: false }) });
    await tick(5);
    t.els.get('symbol')!.value = 'gbp';
    t.els.get('symbol')!.fire('input');
    await tick(250);
    expect(t.els.get('symbol-results')!.options).toHaveLength(1);
    t.els.get('symbol')!.value = 'xyz'; // typed, debounce not fired yet
    t.els.get('symbol')!.fire('input');
    t.els.get('symbol')!.fire('keydown', { key: 'Enter' });
    await tick(5);
    expect(t.quoteSocks()).toEqual(['EURUSD']); // still the default, GBPUSD was not chosen
    await tick(250); // let the pending debounce fire inside this test
  });

  it('does not search before an account is selected', async () => {
    const t = setup({ accounts: [] });
    await tick(5);
    t.els.get('symbol')!.value = 'gbp';
    t.els.get('symbol')!.fire('input');
    await tick(250);
    expect(t.w.requests.filter((r) => r.includes('kind=instrument'))).toEqual([]);
    expect(t.els.get('symbol-results')!.options).toHaveLength(0);
  });
});

describe('the connection status', () => {
  it('returns to connected when another instrument is charted after the quotes dropped', async () => {
    const t = setup({ searchInstrument: () => ({ results: [sres(A, 'GBPUSD')], truncated: false }) });
    await tick(5);
    t.sock('/quotes')[0]!.end(1006);
    expect(t.els.get('conn')!.textContent).toBe('quotes disconnected');
    t.els.get('symbol')!.value = 'gbp';
    t.els.get('symbol')!.fire('input');
    await tick(250);
    t.els.get('symbol')!.fire('keydown', { key: 'Enter' });
    await tick(5);
    expect(t.els.get('conn')!.textContent).toBe('connected');
  });
});
