// UI wiring: configuration, watches, candle feed, context-menu gesture, order panel.

import { CandleAggregator } from './candles.ts';
import type { ChartPort, FillMarker, OrderLine } from './chart/port.ts';
import { displayFor, formatTs } from './display.ts';
import * as api from './api.ts';
import { MenuSession, type SubmitIntent } from './gesture.ts';
import type { AccountInfo, OrderView } from './model.ts';
import { OrderStore } from './store.ts';

const $ = <T extends HTMLElement>(id: string): T => document.getElementById(id) as T;

export class App {
  private store = new OrderStore();
  private agg = new CandleAggregator();
  private closeQuotes: (() => void) | null = null;
  private closeOrders: (() => void) | null = null;
  private gen = 0;
  private baseUrl = '';
  private account = '';
  private firstQuote = true;
  private menu: MenuSession | null = null;

  private chart: ChartPort;
  constructor(chart: ChartPort) { this.chart = chart; }

  private cfg(): api.Config {
    const saved = new URLSearchParams(location.search).get('server');
    return { serverUrl: ($('server-url') as HTMLInputElement).value.trim() || saved || '', token: ($('user') as HTMLSelectElement).value };
  }

  start(): void {
    this.chart.mount($('chart'));
    this.chart.onContextMenuPrice((p, x, y) => this.openMenu(p, x, y));
    this.store.onChange(() => this.render());
    document.addEventListener('pointerdown', (e) => { if (!$('menu').contains(e.target as Node)) this.closeMenu(); });
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape') this.closeMenu(); });
    $('user').addEventListener('change', () => void this.connect());
    $('server-url').addEventListener('change', () => void this.connect());
    $('account').addEventListener('change', () => { this.account = ($('account') as HTMLSelectElement).value; this.watchOrders(); });
    void this.connect();
  }

  private setConn(text: string): void { $('conn').textContent = text; }
  private banner(text: string | null): void {
    const b = $('banner');
    b.hidden = text == null;
    b.textContent = text ?? '';
  }

  private async connect(): Promise<void> {
    const gen = ++this.gen;
    this.closeMenu();
    this.closeQuotes?.(); this.closeQuotes = null;
    this.closeOrders?.(); this.closeOrders = null;
    this.banner(null);
    this.store.clear();
    this.account = '';
    ($('account') as HTMLSelectElement).innerHTML = ''; // the previous user's accounts are not this user's
    this.setConn('connecting');
    const cfg = this.cfg();
    const base = api.baseUrl(cfg.serverUrl);
    if (base !== this.baseUrl) { // another server: its quote clock is unrelated to the candles held
      this.baseUrl = base;
      this.agg = new CandleAggregator();
      this.firstQuote = true;
    }
    let accounts: AccountInfo[];
    try {
      accounts = await api.listAccounts(cfg);
    } catch (e) {
      if (gen !== this.gen) return;
      this.setConn('offline');
      this.banner(`Cannot reach the server: ${e instanceof Error ? e.message : String(e)}`);
      return;
    }
    if (gen !== this.gen) return; // a newer connect() owns the UI
    const sel = $('account') as HTMLSelectElement;
    sel.innerHTML = '';
    for (const a of accounts) {
      const o = document.createElement('option');
      o.value = a.account;
      o.textContent = `${a.account} (${a.owner}${a.rights.includes('execute') ? '' : ', read-only'})`;
      sel.appendChild(o);
    }
    this.account = sel.value;
    this.setConn('connected');
    this.watchQuotes(gen, cfg);
    if (this.account) this.watchOrders();
  }

  private watchQuotes(gen: number, cfg: api.Config): void {
    this.closeQuotes = api.watch<api.QuoteMsg>(cfg, 'market/SYN/quotes', {
      onMessage: (m) => {
        if (gen !== this.gen || m.type !== 'quote') return;
        const c = this.agg.push(m);
        if (!c) return;
        if (this.firstQuote) { this.firstQuote = false; this.chart.setCandles(this.agg.candles); } else this.chart.updateQuote(c);
      },
      onClosed: () => { if (gen === this.gen) this.setConn('quotes disconnected'); },
    });
  }

  private watchOrders(): void {
    // Only the orders watch changes with the account; quotes keep running.
    this.closeMenu();
    this.closeOrders?.(); this.closeOrders = null;
    this.store.clear();
    this.banner(null);
    if (!this.account) return;
    const account = this.account;
    const gen = this.gen;
    const live = (): boolean => gen === this.gen && account === this.account;
    this.closeOrders = api.watch<api.OrdersMsg>(this.cfg(), `accounts/${account}/orders`, {
      onMessage: (m) => {
        if (!live()) return;
        if (m.type === 'snapshot') this.store.applySnapshot(m.orders);
        else if (m.type === 'order_update') this.store.applyOrder(m.order);
        else if (m.type === 'closed' && m.reason === 'grant_revoked') this.banner(`Access to ${account} was revoked.`);
      },
      onClosed: (info) => {
        if (!live()) return;
        if (info.revoked) this.banner(`Access to ${account} was revoked.`);
        else this.banner(`Order updates for ${account} disconnected (code ${info.code}). Order states may be stale.`);
      },
    });
  }

  // ---- gesture ----
  private openMenu(cursorPrice: number, x: number, y: number): void {
    if (!this.account) return;
    let session: MenuSession;
    try {
      session = new MenuSession(this.account, cursorPrice, (i) => void this.submit(i));
    } catch { return; }
    this.menu = session;
    const el = $('menu');
    el.innerHTML = '';
    for (const side of ['buy', 'sell'] as const) {
      const b = document.createElement('button');
      b.textContent = session.labelFor(side);
      b.dataset['side'] = side;
      b.addEventListener('click', () => { if (session.choose(side)) this.closeMenu(); });
      el.appendChild(b);
    }
    el.style.left = `${x}px`;
    el.style.top = `${y}px`;
    el.hidden = false;
  }

  private closeMenu(): void { this.menu = null; const el = $('menu'); el.hidden = true; el.innerHTML = ''; }

  private async submit(i: SubmitIntent): Promise<void> {
    this.store.addSending({ commandId: i.commandId, account: i.account, side: i.side, price: i.price, nowMs: Date.now() });
    const gen = this.gen;
    const cfg = this.cfg();
    const r = await api.submitOrder(cfg, i); // exactly one request, never retried
    if (gen !== this.gen || i.account !== this.account) return; // the user moved to another connection or account
    if (r.kind === 'no_response') { this.store.markUnknownLocal(i.commandId, r.reason); return; }
    if (r.order) { this.store.applyOrder(r.order); return; }
    this.store.markRefusedLocal(i.commandId, `HTTP ${r.status} ${r.errorCode ?? ''}: ${r.errorMessage ?? ''}`.trim());
  }

  // ---- rendering ----
  private render(): void {
    const views = this.store.all();
    const lines: OrderLine[] = [];
    const markers: FillMarker[] = [];
    const tbody = $('orders').querySelector('tbody')!;
    tbody.innerHTML = '';
    for (const v of views) {
      const d = displayFor(v);
      if (d.showLine) lines.push({ id: v.command_id, price: v.price, kind: d.line, side: v.side, label: lineLabel(v, d.label, d.late) });
      if (d.showMarker && v.order?.fill) {
        markers.push({ id: v.command_id, price: v.order.fill.price, timeMs: Math.round(v.order.fill.ts_event / 1e6), side: v.side,
          label: `Fill ${v.order.fill.price} ${formatTs(v.order.fill.ts_event)}${d.late ? ' (late)' : ''}` });
      }
      tbody.appendChild(rowFor(v, d));
    }
    (window as unknown as { __tickbrew?: unknown }).__tickbrew = { lines, markers }; // read by the e2e tests
    this.chart.setOrderLines(lines);
    this.chart.setFillMarkers(markers);
  }
}

function lineLabel(v: OrderView, label: string, late: boolean): string {
  return `${v.side === 'buy' ? 'Buy' : 'Sell'} ${v.quantity} @ ${v.price} · ${label}${late ? ' (late)' : ''}`;
}

function rowFor(v: OrderView, d: ReturnType<typeof displayFor>): HTMLTableRowElement {
  const tr = document.createElement('tr');
  tr.dataset['testid'] = 'order-row';
  tr.setAttribute('data-testid', 'order-row');
  tr.dataset['commandId'] = v.command_id;
  tr.dataset['state'] = d.label.toLowerCase();
  tr.dataset['tone'] = d.tone;
  const c1 = document.createElement('td');
  c1.textContent = `${v.side === 'buy' ? 'Buy' : 'Sell'} limit ${v.quantity} @ ${v.price}`;
  const c2 = document.createElement('td');
  const st = document.createElement('div');
  st.className = 'state';
  st.setAttribute('data-testid', 'order-state');
  st.textContent = d.label + (d.tone === 'unknown' ? ' ?' : '');
  c2.appendChild(st);
  if (d.late) { const l = document.createElement('span'); l.className = 'late'; l.setAttribute('data-testid', 'late'); l.textContent = 'late'; st.appendChild(l); }
  if (d.reason) { const r = document.createElement('div'); r.className = 'reason'; r.setAttribute('data-testid', 'order-reason'); r.textContent = d.reason; c2.appendChild(r); }
  const c3 = document.createElement('td');
  c3.className = 'hist';
  if (v.order) {
    for (const h of v.order.history) {
      const line = document.createElement('div');
      line.textContent = `${h.state} ${formatTs(h.ts_event ?? h.ts_gateway ?? null)}`;
      c3.appendChild(line);
    }
    if (v.order.fill) {
      const f = document.createElement('div');
      f.textContent = `fill ${v.order.fill.price} @ ${formatTs(v.order.fill.ts_event)}`;
      c3.appendChild(f);
    }
  } else {
    c3.textContent = `${d.label.toLowerCase()} ${formatTs(d.tsNs)} (client)`;
  }
  tr.append(c1, c2, c3);
  return tr;
}
