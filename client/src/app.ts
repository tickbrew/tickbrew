// UI wiring: configuration, watches, candle feed, context-menu gesture, order panel.

import { CandleAggregator } from './candles.ts';
import type { ChartPort, FillMarker, OrderLine } from './chart/port.ts';
import { tickToHundredths } from './decimal.ts';
import { displayFor, formatTs, orderLineLabel, orderSummary, quoteReadout } from './display.ts';
import * as api from './api.ts';
import { MenuSession, type SubmitIntent } from './gesture.ts';
import type { OrderView, Quote, SearchResult } from './model.ts';
import { accountLabel, accountParts, decodeSegment, instrumentRef, quotesPath } from './names.ts';
import { OrderStore } from './store.ts';

const $ = <T extends HTMLElement>(id: string): T => document.getElementById(id) as T;

/** The most results the Gateway returns for one search, and how many of this account's the dropdown lists. */
const SEARCH_LIMIT = 200;
const SHOWN_RESULTS = 20;

export class App {
  private store = new OrderStore();
  private agg = new CandleAggregator();
  private closeQuotes: (() => void) | null = null;
  private closeOrders: (() => void) | null = null;
  private gen = 0;
  private baseUrl = '';
  /** Canonical name of the selected account. */
  private account = '';
  /** The charted instrument: its name, `<kind>/<symbol>` relative to the account, decoded symbol, and order tick. */
  private instrument: { path: string; ref: string; symbol: string; tick: number | null } | null = null;
  private instGen = 0;
  private searchSeq = 0;
  private searchTimer: ReturnType<typeof setTimeout> | null = null;
  /** The typed text has not been answered yet: the list shown (if any) is for older text. */
  private searchPending = false;
  private firstQuote = true;
  private menu: MenuSession | null = null;

  private chart: ChartPort;
  constructor(chart: ChartPort) { this.chart = chart; }

  /** The connection settings, or the refused Server value when it is not an absolute http(s) URL. */
  private parseCfg(): { cfg: api.Config } | { invalid: string } {
    const saved = new URLSearchParams(location.search).get('server');
    const raw = ($('server-url') as HTMLInputElement).value.trim() || saved || '';
    const serverUrl = api.validServerUrl(raw);
    if (serverUrl === null) return { invalid: raw };
    return { cfg: { serverUrl, token: ($('user') as HTMLSelectElement).value } };
  }

  /** The settings of an established connection; connect() has already refused an invalid Server value. */
  private cfg(): api.Config {
    const p = this.parseCfg();
    if ('invalid' in p) throw new Error(`Invalid server URL: ${p.invalid}`);
    return p.cfg;
  }

  start(): void {
    document.documentElement.dataset['theme'] = 'dark'; // the chart is created dark
    this.chart.onThemeChanged((mode) => { document.documentElement.dataset['theme'] = mode; });
    this.chart.mount($('chart'));
    this.chart.onContextMenuPrice((p, x, y) => this.openMenu(p, x, y));
    this.store.onChange(() => this.render());
    document.addEventListener('pointerdown', (e) => {
      if (!$('menu').contains(e.target as Node)) this.closeMenu();
      if (!$('symbol-results').contains(e.target as Node) && e.target !== $('symbol')) this.hideResults();
    });
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape') { this.closeMenu(); this.hideResults(); } });
    $('user').addEventListener('change', () => void this.connect());
    $('server-url').addEventListener('change', () => void this.connect());
    $('account').addEventListener('change', () => {
      this.account = ($('account') as HTMLSelectElement).value;
      this.resetSearch();
      this.watchOrders();
      void this.useDefaultInstrument(this.gen);
    });
    $('symbol').addEventListener('input', () => {
      if (this.searchTimer) clearTimeout(this.searchTimer);
      this.searchPending = true; // what is listed answers older text
      this.searchTimer = setTimeout(() => void this.runSearch(), 150);
    });
    $('symbol').addEventListener('keydown', (e) => {
      if ((e as KeyboardEvent).key !== 'Enter' || this.searchPending) return;
      const first = $('symbol-results').querySelector('li[data-path]') as HTMLElement | null;
      if (first?.dataset['path']) void this.chooseInstrument(first.dataset['path'], this.gen);
    });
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
    this.stopInstrument();
    this.resetSearch();
    this.closeOrders?.(); this.closeOrders = null;
    this.banner(null);
    this.store.clear();
    this.account = '';
    ($('account') as HTMLSelectElement).innerHTML = ''; // the previous user's accounts are not this user's
    this.setConn('connecting');
    const parsed = this.parseCfg();
    if ('invalid' in parsed) {
      this.setConn('offline');
      this.banner(`Invalid server URL: ${parsed.invalid}`);
      return;
    }
    const cfg = parsed.cfg;
    const base = api.baseUrl(cfg.serverUrl);
    if (base !== this.baseUrl) { // another server: its quote clock is unrelated to the candles held
      this.baseUrl = base;
      this.agg = new CandleAggregator();
      this.firstQuote = true;
    }
    let accounts: SearchResult[];
    try {
      accounts = await api.searchAccounts(cfg);
    } catch (e) {
      if (gen !== this.gen) return;
      this.setConn('offline');
      this.banner(`Cannot reach the server: ${e instanceof Error ? e.message : String(e)}`);
      return;
    }
    if (gen !== this.gen) return; // a newer connect() owns the UI
    this.fillAccounts(accounts);
    this.account = ($('account') as HTMLSelectElement).value;
    this.setConn('connected');
    if (this.account) { this.watchOrders(); void this.useDefaultInstrument(gen); }
  }

  private fillAccounts(accounts: SearchResult[]): void {
    const sel = $('account') as HTMLSelectElement;
    sel.innerHTML = '';
    for (const a of accounts) {
      const o = document.createElement('option');
      o.value = a.path;
      o.textContent = accountLabel(a.path);
      sel.appendChild(o);
    }
  }

  /**
   * The selected account was renamed (`closed/renamed`, 4410): the old name is gone and its records are not carried over.
   * Follow it: select the account under its new name and open its watches again. Both watches report the rename; the
   * first one moves `this.account`, which makes the other one stale.
   */
  private async followRename(old: string, newPath: string | undefined): Promise<void> {
    if (this.account !== old) return;
    const gen = this.gen;
    const pending = newPath ?? '';
    this.account = pending;
    this.stopInstrument();
    this.closeOrders?.(); this.closeOrders = null;
    this.store.clear();
    this.resetSearch();
    let accounts: SearchResult[];
    try {
      accounts = await api.searchAccounts(this.cfg());
    } catch (e) {
      if (gen !== this.gen || this.account !== pending) return;
      this.setConn('offline');
      this.banner(`Cannot reach the server: ${e instanceof Error ? e.message : String(e)}`);
      return;
    }
    if (gen !== this.gen || this.account !== pending) return; // the user moved on meanwhile
    this.fillAccounts(accounts);
    const sel = $('account') as HTMLSelectElement;
    if (newPath !== undefined && accounts.some((a) => a.path === newPath)) sel.value = newPath;
    this.account = sel.value;
    if (!this.account) { this.banner(`Account ${accountLabel(old)} was renamed; no account is available.`); return; }
    this.watchOrders();
    void this.useDefaultInstrument(gen);
    this.banner(`Account ${accountLabel(old)} was renamed; now showing ${accountLabel(this.account)}.`);
  }

  // ---- instruments ----
  /** Adapter and environment of the selected account; the search is further restricted to the account's own instruments. */
  private accountFilter(): { adapter?: string; environment?: string } {
    const p = accountParts(this.account);
    return p ? { adapter: p.adapter, environment: p.environment } : {};
  }

  private stopInstrument(): void {
    this.instGen++;
    this.closeQuotes?.(); this.closeQuotes = null;
    this.instrument = null;
    if ($('conn').textContent === 'quotes disconnected') this.setConn('connected'); // that was the dropped watch's state
    this.showQuote(null, '');
    if (!this.firstQuote) this.chart.setCandles([]); // the previous instrument's prices mean nothing for the next
    this.agg = new CandleAggregator();
    this.firstQuote = true;
    this.render(); // no instrument: no order lines or fill markers on the chart
  }

  private showQuote(q: Quote | null, symbol: string): void {
    const r = q ? quoteReadout(q) : { bid: '', ask: '', bidSize: '', askSize: '' };
    $('quote-symbol').textContent = symbol;
    $('quote-bid').textContent = r.bid;
    $('quote-bid-size').textContent = r.bidSize;
    $('quote-ask').textContent = r.ask;
    $('quote-ask-size').textContent = r.askSize;
  }

  /** The account's first instrument as it announces them (`<account>/instruments`; a search could be filled by other accounts'). */
  private async useDefaultInstrument(gen: number): Promise<void> {
    const account = this.account;
    this.stopInstrument();
    if (!account) return;
    const inst = this.instGen;
    let list: api.InstrumentEntry[];
    try {
      list = await api.listInstruments(this.cfg(), account);
    } catch (e) {
      if (gen === this.gen && account === this.account && inst === this.instGen) this.banner(`Cannot list instruments: ${e instanceof Error ? e.message : String(e)}`);
      return;
    }
    if (gen !== this.gen || account !== this.account || inst !== this.instGen) return;
    const first = list.find((r) => instrumentRef(r.path, account) !== null);
    if (first) await this.chooseInstrument(first.path, gen);
  }

  /** Chart an instrument of the selected account: read its entry and last quote, then watch its quotes. */
  private async chooseInstrument(path: string, gen: number): Promise<void> {
    const account = this.account;
    const ref = instrumentRef(path, account);
    if (!ref || gen !== this.gen) return;
    this.hideResults();
    ($('symbol') as HTMLInputElement).value = '';
    this.stopInstrument();
    const inst = this.instGen;
    const cfg = this.cfg();
    const symbol = decodeSegment(ref.slice(ref.indexOf('/') + 1));
    const live = (): boolean => gen === this.gen && account === this.account && inst === this.instGen;
    this.instrument = { path, ref, symbol, tick: null };
    this.render(); // the chart now shows this instrument's orders only
    this.showQuote(null, symbol);
    const entry = await api.readInstrument(cfg, path).catch(() => null);
    if (!live()) return;
    this.instrument.tick = tickToHundredths(entry?.tick_size);
    const last = await api.readLastQuote(cfg, path).catch(() => null);
    if (!live()) return;
    if (last) this.onQuote(last, symbol);
    this.closeQuotes = api.watch<api.QuoteMsg>(cfg, quotesPath(path), {
      onMessage: (m) => { if (live() && m.type === 'quote') this.onQuote(m, symbol); },
      onClosed: (info) => {
        if (!live()) return;
        if (info.renamed) void this.followRename(account, info.renamed.path);
        else if (info.revoked) this.banner(`Access to ${account} was revoked.`);
        else this.setConn('quotes disconnected');
      },
    });
  }

  private onQuote(q: Quote, symbol: string): void {
    this.showQuote(q, symbol);
    const c = this.agg.push(q);
    if (!c) return;
    if (this.firstQuote) { this.firstQuote = false; this.chart.setCandles(this.agg.candles); } else this.chart.updateQuote(c);
  }

  /** Forget the typed text and everything listed for it (another account or connection). */
  private resetSearch(): void {
    ($('symbol') as HTMLInputElement).value = '';
    this.hideResults();
  }

  private hideResults(): void {
    this.searchPending = false;
    this.searchSeq++; // an answer still in flight is dropped
    if (this.searchTimer) { clearTimeout(this.searchTimer); this.searchTimer = null; }
    const ul = $('symbol-results');
    ul.innerHTML = '';
    ul.hidden = true;
  }

  private async runSearch(): Promise<void> {
    const text = ($('symbol') as HTMLInputElement).value.trim();
    const account = this.account;
    if (text === '' || !account) { this.hideResults(); return; }
    const seq = ++this.searchSeq;
    const gen = this.gen;
    const still = (): boolean => seq === this.searchSeq && account === this.account && gen === this.gen;
    let page: api.SearchPage;
    try {
      // The Gateway filters by adapter and environment only, not by account: ask for the most it gives, then keep this account's.
      page = await api.searchInstruments(this.cfg(), { q: text, ...this.accountFilter(), limit: SEARCH_LIMIT });
    } catch (e) {
      if (still()) this.showResults([], `Search failed: ${e instanceof Error ? e.message : String(e)}`, false);
      return;
    }
    if (!still()) return;
    this.searchPending = false;
    this.showResults(page.results.filter((r) => instrumentRef(r.path, account) !== null).slice(0, SHOWN_RESULTS), null, page.truncated);
  }

  private showResults(results: SearchResult[], error: string | null, truncated: boolean): void {
    const ul = $('symbol-results');
    ul.innerHTML = '';
    for (const r of results) {
      const li = document.createElement('li');
      li.setAttribute('data-testid', 'symbol-result');
      li.dataset['path'] = r.path;
      const parts = accountParts(r.path.replace(/\/instruments\/.*$/, ''));
      const where = [r.adapter ?? parts?.adapter, r.broker ?? parts?.broker, r.environment ?? parts?.environment].filter((x) => x).join(' · ');
      const title = document.createElement('span');
      title.className = 'title';
      title.textContent = r.title;
      const meta = document.createElement('span');
      meta.className = 'meta';
      meta.textContent = where;
      li.append(title, meta);
      li.addEventListener('click', () => void this.chooseInstrument(r.path, this.gen));
      ul.appendChild(li);
    }
    if (results.length === 0 || truncated) {
      const li = document.createElement('li');
      li.className = 'none';
      li.setAttribute('data-testid', results.length === 0 ? 'symbol-none' : 'symbol-more');
      li.textContent = error
        ?? (results.length === 0 ? (truncated ? `No matches among the first ${SEARCH_LIMIT} results; refine your search` : 'No instruments found')
          : 'More results exist; refine your search');
      ul.appendChild(li);
    }
    ul.hidden = false;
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
    this.closeOrders = api.watch<api.OrdersMsg>(this.cfg(), `${account}/orders`, {
      onMessage: (m) => {
        if (!live()) return;
        if (m.type === 'snapshot') this.store.applySnapshot(m.orders);
        else if (m.type === 'order_update') this.store.applyOrder(m.order);
        else if (m.type === 'closed' && m.reason === 'grant_revoked') this.banner(`Access to ${account} was revoked.`);
      },
      onClosed: (info) => {
        if (!live()) return;
        if (info.renamed) void this.followRename(account, info.renamed.path);
        else if (info.revoked) this.banner(`Access to ${account} was revoked.`);
        else this.banner(`Order updates for ${account} disconnected (code ${info.code}). Order states may be stale.`);
      },
    });
  }

  // ---- gesture ----
  private openMenu(cursorPrice: number, x: number, y: number): void {
    const inst = this.instrument;
    if (!this.account || !inst || inst.tick === null) return; // no instrument, or a tick the order gesture cannot snap to
    let session: MenuSession;
    try {
      session = new MenuSession(this.account, inst.ref, cursorPrice, (i) => void this.submit(i), undefined, inst.tick);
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
    this.store.addSending({ commandId: i.commandId, account: i.account, symbol: decodeSegment(i.instrument.slice(i.instrument.indexOf('/') + 1)), side: i.side, price: i.price, nowMs: Date.now() });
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
    const symbol = this.instrument?.symbol;
    for (const v of views) {
      const d = displayFor(v);
      // The chart shows the charted instrument's orders only; the panel lists the whole account.
      const onChart = symbol !== undefined && (v.order ? v.order.symbol : v.symbol) === symbol;
      if (!onChart) { tbody.appendChild(rowFor(v, d)); continue; }
      if (d.showLine && v.price !== '') lines.push({ id: v.command_id, price: v.price, kind: d.line, side: v.side, label: orderLineLabel(v, d.label, d.late) });
      for (const [i, f] of d.fills.entries()) {
        markers.push({ id: `${v.command_id}#${i}`, orderId: v.command_id, price: f.price, timeMs: Math.round(f.ts_event / 1e6), side: v.side,
          label: `Fill ${f.quantity} @ ${f.price} ${formatTs(f.ts_event)}${d.late ? ' (late)' : ''}` });
      }
      tbody.appendChild(rowFor(v, d));
    }
    (window as unknown as { __tickbrew?: unknown }).__tickbrew = { lines, markers }; // read by the e2e tests
    this.chart.setOrderLines(lines);
    this.chart.setFillMarkers(markers);
  }
}

function rowFor(v: OrderView, d: ReturnType<typeof displayFor>): HTMLTableRowElement {
  const tr = document.createElement('tr');
  tr.dataset['testid'] = 'order-row';
  tr.setAttribute('data-testid', 'order-row');
  tr.dataset['commandId'] = v.command_id;
  tr.dataset['state'] = d.key;
  tr.dataset['tone'] = d.tone;
  const c1 = document.createElement('td');
  c1.textContent = orderSummary(v);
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
    for (const fl of d.fills) {
      const f = document.createElement('div');
      f.setAttribute('data-testid', 'fill-entry');
      f.textContent = `fill ${fl.quantity} @ ${fl.price} ${formatTs(fl.ts_event)}`;
      c3.appendChild(f);
    }
  } else {
    c3.textContent = `${d.label.toLowerCase()} ${formatTs(d.tsNs)} (client)`;
  }
  tr.append(c1, c2, c3);
  return tr;
}
