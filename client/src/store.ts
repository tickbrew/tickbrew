// Client order state: merges authoritative orders (snapshot / updates / POST responses) with local placeholders.

import type { Order, OrderView } from './model.ts';
import { linePrice } from './display.ts';

export class OrderStore {
  private views = new Map<string, OrderView>();
  private listeners: Array<() => void> = [];

  onChange(cb: () => void): void { this.listeners.push(cb); }
  private emit(): void { for (const l of this.listeners) l(); }

  all(): OrderView[] { return [...this.views.values()].sort((a, b) => a.localTs - b.localTs); }
  get(commandId: string): OrderView | undefined { return this.views.get(commandId.toLowerCase()); }
  clear(): void { this.views.clear(); this.emit(); }

  addSending(v: { commandId: string; account: string; symbol?: string; side: 'buy' | 'sell'; price: string; nowMs: number }): void {
    this.views.set(v.commandId.toLowerCase(), {
      command_id: v.commandId, account: v.account, ...(v.symbol !== undefined ? { symbol: v.symbol } : {}), side: v.side, price: v.price, quantity: '1', local: 'sending', localTs: v.nowMs,
    });
    this.emit();
  }

  /** The POST failed without a response: the outcome is unknown, never resent. */
  markUnknownLocal(commandId: string, reason: string): void {
    const v = this.get(commandId);
    if (!v || v.order) return; // an authoritative order always wins
    v.local = 'unknown';
    v.localReason = reason;
    this.emit();
  }

  /** The Gateway answered the POST with an error: it never reached the engine. Terminal, shows the reason. */
  markRefusedLocal(commandId: string, reason: string): void {
    const v = this.get(commandId);
    if (!v || v.order) return;
    v.local = 'refused';
    v.localReason = reason;
    this.emit();
  }

  /** Apply an authoritative order (watch update, snapshot item, POST response). */
  applyOrder(o: Order, nowMs: number = Date.now()): void {
    if (this.put(o, nowMs)) this.emit();
  }

  private put(o: Order, nowMs: number): boolean {
    const key = o.command_id.toLowerCase();
    const prev = this.views.get(key);
    // A POST response can arrive after a newer watch update: never go back in history.
    if (prev?.order && prev.order.history.length > o.history.length) return false;
    const first = o.history[0];
    const ts = prev?.localTs ?? (first?.ts_gateway ?? first?.ts_event ?? nowMs * 1e6) / 1e6;
    this.views.set(key, {
      command_id: o.command_id, account: o.path, side: o.side, price: linePrice(o), quantity: o.quantity,
      order: o, localTs: ts, localLate: prev?.local === 'unknown' || prev?.localLate === true,
    });
    return true;
  }

  applySnapshot(orders: Order[]): void {
    const keep = new Set(orders.map((o) => o.command_id.toLowerCase()));
    for (const k of [...this.views.keys()]) if (this.views.get(k)!.order && !keep.has(k)) this.views.delete(k);
    for (const o of orders) this.put(o, Date.now());
    this.emit();
  }
}
