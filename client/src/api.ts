// HTTP + WebSocket access to the Gateway (docs/gateway-api-v0.md). Bearer header for HTTP, subprotocols for WS.

import type { AccountInfo, Order, Quote } from './model.ts';
import { submitBody, type SubmitIntent } from './gesture.ts';

export interface Config { serverUrl: string; token: string }

export function baseUrl(serverUrl: string): string {
  return serverUrl === '' ? window.location.origin : serverUrl.replace(/\/+$/, '');
}

function nsUrl(cfg: Config, path: string): string {
  return `${baseUrl(cfg.serverUrl)}/v0/ns/${path}`;
}

function wsUrl(cfg: Config, path: string): string {
  return nsUrl(cfg, path).replace(/^http/, 'ws');
}

export function authHeaders(token: string): Record<string, string> {
  return { Authorization: `Bearer ${token}` };
}

export function wsProtocols(token: string): string[] {
  return ['tickbrew.v0', `bearer.${token}`];
}

export async function listAccounts(cfg: Config): Promise<AccountInfo[]> {
  const r = await fetch(nsUrl(cfg, 'accounts'), { headers: authHeaders(cfg.token) });
  if (!r.ok) throw new Error(`accounts: HTTP ${r.status}`);
  return ((await r.json()) as { accounts: AccountInfo[] }).accounts;
}

export type SubmitResult =
  | { kind: 'response'; status: number; order?: Order; errorCode?: string; errorMessage?: string }
  | { kind: 'no_response'; reason: string };

/** Exactly one fetch; never retried. A failure without a response is reported as `no_response`. */
export async function submitOrder(cfg: Config, intent: SubmitIntent): Promise<SubmitResult> {
  let r: Response;
  try {
    r = await fetch(nsUrl(cfg, `accounts/${intent.account}/orders`), {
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
  onClosed(info: { code: number; reason?: string; revoked: boolean }): void;
}

/** Open a watch. Returns a close function. A `closed/grant_revoked` message or close code 4403 means revoked. */
export function watch<T extends { type?: string; reason?: string }>(cfg: Config, path: string, h: WatchHandlers<T>): () => void {
  const ws = new WebSocket(wsUrl(cfg, path), wsProtocols(cfg.token));
  let revoked = false;
  let manual = false;
  ws.onmessage = (ev) => {
    if (manual) return;
    let m: T;
    try { m = JSON.parse(String(ev.data)) as T; } catch { return; }
    if (m.type === 'closed' && m.reason === 'grant_revoked') revoked = true;
    h.onMessage(m);
  };
  ws.onclose = (ev) => {
    if (manual) return;
    h.onClosed({ code: ev.code, reason: ev.reason, revoked: revoked || ev.code === 4403 });
  };
  return () => { manual = true; ws.onmessage = null; ws.onclose = null; ws.close(); };
}

export type OrdersMsg =
  | { type: 'snapshot'; orders: Order[] }
  | { type: 'order_update'; order: Order }
  | { type: 'closed'; reason: string };

export type QuoteMsg = ({ type: 'quote' } & Quote) | { type: 'closed'; reason: string };
