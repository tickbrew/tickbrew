// HTTP + WebSocket access to the Gateway (docs/gateway-api-v1.md). Bearer header for HTTP, subprotocols for WS.

import type { Order, Quote, SearchResult } from './model.ts';
import { httpPath, quotesPath } from './names.ts';
import { submitBody, type SubmitIntent } from './gesture.ts';

export interface Config { serverUrl: string; token: string }

/** `''` (same origin) or the value when it is an absolute http(s) URL; null when it is anything else. */
export function validServerUrl(value: string): string | null {
  if (value === '') return '';
  try {
    const u = new URL(value);
    return (u.protocol === 'http:' || u.protocol === 'https:') && u.host !== '' ? value : null;
  } catch { return null; }
}

export function baseUrl(serverUrl: string): string {
  return serverUrl === '' ? window.location.origin : serverUrl.replace(/\/+$/, '');
}

/** URL of a canonical name (`adapter:/...`, `search:?...`): the scheme colon is dropped, segments stay as delivered. */
function nsUrl(cfg: Config, canonical: string): string {
  return `${baseUrl(cfg.serverUrl)}/v1/ns/${httpPath(canonical)}`;
}

function wsUrl(cfg: Config, path: string): string {
  return nsUrl(cfg, path).replace(/^http/, 'ws');
}

export function authHeaders(token: string): Record<string, string> {
  return { Authorization: `Bearer ${token}` };
}

export function wsProtocols(token: string): string[] {
  return ['tickbrew.v1', `bearer.${token}`];
}

export interface SearchPage { results: SearchResult[]; /** More results matched than the limit returned. */ truncated: boolean }

async function search(cfg: Config, query: string): Promise<SearchPage> {
  const r = await fetch(nsUrl(cfg, `search:?${query}`), { headers: authHeaders(cfg.token) });
  if (!r.ok) throw new Error(`search: HTTP ${r.status}`);
  const b = (await r.json()) as { results: SearchResult[]; truncated?: boolean };
  return { results: b.results, truncated: b.truncated === true };
}

/** The accounts the caller can read (`search:?kind=account`); each result's `path` is the account's canonical name. */
export async function searchAccounts(cfg: Config): Promise<SearchResult[]> {
  return (await search(cfg, 'kind=account')).results;
}

export interface InstrumentQuery { q: string; adapter?: string; environment?: string; limit?: number }

/** Instruments matching `q` among what the caller can read (`search:?kind=instrument&q=...`). */
export function searchInstruments(cfg: Config, f: InstrumentQuery): Promise<SearchPage> {
  const parts = ['kind=instrument'];
  if (f.q !== '') parts.push(`q=${encodeURIComponent(f.q)}`);
  if (f.adapter) parts.push(`adapter=${encodeURIComponent(f.adapter)}`);
  if (f.environment) parts.push(`environment=${encodeURIComponent(f.environment)}`);
  if (f.limit !== undefined) parts.push(`limit=${f.limit}`);
  return search(cfg, parts.join('&'));
}

export interface InstrumentEntry { path: string; symbol: string; kind: string; tick_size?: string; price_precision?: number }

/** The instruments of one account in the order the engine announced them (`<account>/instruments`). */
export async function listInstruments(cfg: Config, account: string): Promise<InstrumentEntry[]> {
  const r = await fetch(nsUrl(cfg, `${account}/instruments`), { headers: authHeaders(cfg.token) });
  if (!r.ok) throw new Error(`instruments: HTTP ${r.status}`);
  const list = ((await r.json()) as { instruments?: InstrumentEntry[] }).instruments;
  if (!Array.isArray(list)) throw new Error('instruments: unexpected response');
  return list;
}

/** The instrument entry (`<account>/instruments/<kind>/<symbol>`), or null when it cannot be read. */
export async function readInstrument(cfg: Config, instrumentPath: string): Promise<InstrumentEntry | null> {
  const r = await fetch(nsUrl(cfg, instrumentPath), { headers: authHeaders(cfg.token) });
  return r.ok ? ((await r.json()) as InstrumentEntry) : null;
}

/** The last quote of an instrument; null before the first one (`404`). Read first, then watch. */
export async function readLastQuote(cfg: Config, instrumentPath: string): Promise<Quote | null> {
  const r = await fetch(nsUrl(cfg, quotesPath(instrumentPath)), { headers: authHeaders(cfg.token) });
  if (r.status === 404) return null;
  if (!r.ok) throw new Error(`quotes: HTTP ${r.status}`);
  return (await r.json()) as Quote;
}

export type SubmitResult =
  | { kind: 'response'; status: number; order?: Order; errorCode?: string; errorMessage?: string }
  | { kind: 'no_response'; reason: string };

/** Exactly one fetch; never retried. A failure without a response is reported as `no_response`. */
export async function submitOrder(cfg: Config, intent: SubmitIntent): Promise<SubmitResult> {
  let r: Response;
  try {
    r = await fetch(nsUrl(cfg, `${intent.account}/orders`), {
      method: 'POST',
      headers: { ...authHeaders(cfg.token), 'Content-Type': 'application/json' },
      body: JSON.stringify(submitBody(intent)),
    });
  } catch (e) {
    return { kind: 'no_response', reason: `no response from server (${e instanceof Error ? e.message : String(e)})` };
  }
  let body: unknown = null;
  try { body = await r.json(); } catch { /* unreadable body */ }
  const b = body as { order?: Order; error?: { code?: string; message?: string } } | null;
  if (r.ok && b?.order) return { kind: 'response', status: r.status, order: b.order };
  // Only a contract error (code present) proves the Gateway did not forward the command. Anything else (a 2xx
  // without an order, a truncated body, a proxy error page) leaves the outcome open: the order may exist.
  if (!r.ok && b?.error?.code) return { kind: 'response', status: r.status, errorCode: b.error.code, errorMessage: b.error.message };
  return { kind: 'no_response', reason: `unusable response (HTTP ${r.status})` };
}

export interface WatchHandlers<T> {
  onMessage(msg: T): void;
  /** `renamed` is set when the account was renamed (`closed/renamed`, code 4410); `path` is its new name when the message arrived. */
  onClosed(info: { code: number; reason?: string; revoked: boolean; renamed?: { path?: string } }): void;
}

/**
 * Open a watch on a canonical name. Returns a close function. A `closed/grant_revoked` message or close code 4403 means
 * revoked; a `closed/renamed` message or close code 4410 means the account has a new name.
 */
export function watch<T extends { type?: string; reason?: string; path?: string }>(cfg: Config, path: string, h: WatchHandlers<T>): () => void {
  const ws = new WebSocket(wsUrl(cfg, path), wsProtocols(cfg.token));
  let revoked = false;
  let renamedTo: string | undefined;
  let renamed = false;
  let manual = false;
  ws.onmessage = (ev) => {
    if (manual) return;
    let m: T;
    try { m = JSON.parse(String(ev.data)) as T; } catch { return; }
    if (m.type === 'closed' && m.reason === 'grant_revoked') revoked = true;
    if (m.type === 'closed' && m.reason === 'renamed') { renamed = true; renamedTo = typeof m.path === 'string' ? m.path : undefined; }
    h.onMessage(m);
  };
  ws.onclose = (ev) => {
    if (manual) return;
    const isRenamed = renamed || ev.code === 4410;
    h.onClosed({
      code: ev.code, reason: ev.reason, revoked: !isRenamed && (revoked || ev.code === 4403),
      ...(isRenamed ? { renamed: renamedTo === undefined ? {} : { path: renamedTo } } : {}),
    });
  };
  return () => { manual = true; ws.onmessage = null; ws.onclose = null; ws.close(); };
}

export type OrdersMsg =
  | { type: 'snapshot'; orders: Order[] }
  | { type: 'order_update'; order: Order }
  | { type: 'closed'; reason: string; path?: string };

export type QuoteMsg = ({ type: 'quote' } & Quote) | { type: 'closed'; reason: string; path?: string };
