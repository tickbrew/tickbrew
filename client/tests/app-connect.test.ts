import { afterEach, describe, expect, it, vi } from 'vitest';
import { App } from '../src/app.ts';
import type { ChartPort } from '../src/chart/port.ts';

afterEach(() => vi.unstubAllGlobals());

// A tiny DOM: only what App touches. No DOM library is available in this project.
class El {
  hidden = false;
  textContent = '';
  style: Record<string, string> = {};
  dataset: Record<string, string> = {};
  options: El[] = [];
  private _value = '';
  private listeners = new Map<string, Array<() => void>>();
  set innerHTML(_v: string) { this.options = []; }
  get innerHTML(): string { return this.options.map((o) => o.textContent).join(''); }
  get value(): string { return this.options.length > 0 && this._value === '' ? this.options[0]!.value : this._value; }
  set value(v: string) { this._value = v; }
  appendChild(c: El): El { this.options.push(c); return c; }
  addEventListener(type: string, fn: () => void): void { this.listeners.set(type, [...(this.listeners.get(type) ?? []), fn]); }
  fire(type: string): void { for (const fn of this.listeners.get(type) ?? []) fn(); }
  contains(): boolean { return false; }
  querySelector(): El { return new El(); }
}

function setup() {
  const els = new Map<string, El>();
  for (const id of ['server-url', 'user', 'account', 'conn', 'banner', 'menu', 'orders', 'chart', 'symbol', 'symbol-results', 'quote-symbol', 'quote-bid', 'quote-bid-size', 'quote-ask', 'quote-ask-size']) els.set(id, new El());
  els.get('user')!.value = 'dev-alice';
  vi.stubGlobal('document', {
    getElementById: (id: string) => els.get(id),
    createElement: () => new El(),
    addEventListener: () => {},
    documentElement: { dataset: {} },
  });
  vi.stubGlobal('location', { search: '', origin: 'http://h:1' });
  vi.stubGlobal('window', { location: { origin: 'http://h:1' } });
  class FakeWS { onmessage = null; onclose = null; close = vi.fn(); constructor(_u: string, _p: string[]) {} }
  vi.stubGlobal('WebSocket', FakeWS);
  // Only the account searches are held; any other request (instrument search, entries, quotes) finds nothing.
  const pending: Array<{ token: string; resolve: (accounts: unknown[]) => void }> = [];
  vi.stubGlobal('fetch', (url: string, init: { headers: Record<string, string> }) =>
    new Promise((resolve) => {
      if (!url.includes('/v1/ns/search?kind=account')) { resolve({ ok: true, status: 200, json: async () => ({ results: [] }) }); return; }
      pending.push({
        token: init.headers['Authorization']!.replace('Bearer ', ''),
        resolve: (accounts) => resolve({ ok: true, status: 200, json: async () => ({ results: accounts }) }),
      });
    }));
  const chart: ChartPort = {
    mount() {}, onThemeChanged() {}, onContextMenuPrice() {}, setCandles() {}, updateQuote() {}, setOrderLines() {}, setFillMarkers() {},
  } as unknown as ChartPort;
  const app = new App(chart);
  app.start();
  return { els, pending, app };
}

const SIM1 = 'adapter:/sim/TickBrew/sim/SIM-001', SIM2 = 'adapter:/sim/TickBrew/sim/SIM-002';
const acct = (path: string) => { const [adapter, broker, environment, number] = path.slice('adapter:/'.length).split('/'); return { path, kind: 'account', title: number, adapter, broker, environment }; };
const tick = () => new Promise((r) => setTimeout(r, 0));

describe('App.connect when the user changes', () => {
  it('shows not-connected and an empty account list while the new user loads, then fills it', async () => {
    const { els, pending } = setup();
    pending[0]!.resolve([acct(SIM1)]);
    await tick();
    expect(els.get('conn')!.textContent).toBe('connected');
    expect(els.get('account')!.options).toHaveLength(1);

    els.get('user')!.value = 'dev-bob';
    els.get('user')!.fire('change');
    expect(pending[1]!.token).toBe('dev-bob');
    // bob's accounts have not arrived: nothing of alice's may be shown as current
    expect(els.get('conn')!.textContent).not.toBe('connected');
    expect(els.get('account')!.options).toHaveLength(0);

    pending[1]!.resolve([acct(SIM2)]);
    await tick();
    expect(els.get('conn')!.textContent).toBe('connected');
    expect(els.get('account')!.options.map((o) => o.value)).toEqual([SIM2]);
  });

  it('lists accounts by their decoded name parts', async () => {
    const { els, pending } = setup();
    pending[0]!.resolve([acct('adapter:/cTrader/Fusion%20Markets/demo/10161651')]);
    await tick();
    expect(els.get('account')!.options.map((o) => o.textContent)).toEqual(['cTrader · Fusion Markets · demo · 10161651']);
    expect(els.get('account')!.options.map((o) => o.value)).toEqual(['adapter:/cTrader/Fusion%20Markets/demo/10161651']);
  });
});
