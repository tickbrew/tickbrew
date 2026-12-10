// Client-side candle aggregation from quote watch messages. Uses bid at a fixed interval.

import type { Quote } from './model.ts';

export const INTERVAL_MS = 5000;

export interface Candle { time: number; open: number; high: number; low: number; close: number }

export class CandleAggregator {
  readonly candles: Candle[] = [];
  private readonly intervalMs: number;
  constructor(intervalMs: number = INTERVAL_MS) { this.intervalMs = intervalMs; }

  /** Returns the candle that changed. Quotes older than the current candle are ignored. */
  push(q: Quote): Candle | null {
    const ms = Math.round(q.ts_event / 1e6);
    const bucket = Math.floor(ms / this.intervalMs) * this.intervalMs;
    const price = Number(q.bid); // chart geometry only
    if (!Number.isFinite(price)) return null;
    const last = this.candles[this.candles.length - 1];
    if (last && bucket < last.time) return null;
    if (last && last.time === bucket) {
      last.high = Math.max(last.high, price);
      last.low = Math.min(last.low, price);
      last.close = price;
      return last;
    }
    const c: Candle = { time: bucket, open: price, high: price, low: price, close: price };
    this.candles.push(c);
    return c;
  }
}
