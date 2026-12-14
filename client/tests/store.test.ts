import { describe, expect, it } from 'vitest';
import { CandleAggregator } from '../src/candles.ts';
import type { Order } from '../src/model.ts';
import { OrderStore } from '../src/store.ts';

const mk = (state: Order['state'], n: number, extra: Partial<Order> = {}): Order => ({
  command_id: 'AAAAAAAA-0000-4000-8000-000000000001', path: 'adapter:/sim/TickBrew/sim/SIM-001', symbol: 'SYN', side: 'buy', order_type: 'limit', quantity: '1',
  price: '99.75', state, history: Array.from({ length: n }, (_, i) => ({ state: `s${i}`, ts_gateway: 1 + i })), ...extra });

describe('order store', () => {
  it('Sending becomes the authoritative order, keyed case-insensitively', () => {
    const s = new OrderStore();
    s.addSending({ commandId: 'aaaaaaaa-0000-4000-8000-000000000001', account: 'SIM-001', side: 'buy', price: '99.75', nowMs: 5 });
    expect(s.all()[0]!.local).toBe('sending');
    s.applyOrder(mk('forwarded', 1));
    expect(s.all()).toHaveLength(1);
    expect(s.all()[0]!.order?.state).toBe('forwarded');
  });
  it('the line price is the limit price, the trigger for a stop, and fills[] are kept as received', () => {
    const s = new OrderStore();
    const fills = [{ price: '99.75', quantity: '1', ts_event: 5, trade_id: 't', position_id: 'p' }];
    s.applyOrder(mk('partially_filled', 2, { quantity: '3', filled_quantity: '1', fills }));
    expect(s.all()[0]!.price).toBe('99.75');
    expect(s.all()[0]!.order?.fills).toEqual(fills);
    s.applyOrder(mk('accepted', 3, { order_type: 'stop', price: null, trigger_price: '100.75' }));
    expect(s.all()[0]!.price).toBe('100.75');
  });
  it('a stale POST response never overwrites a newer watch update', () => {
    const s = new OrderStore();
    s.applyOrder(mk('accepted', 3));
    s.applyOrder(mk('forwarded', 1));
    expect(s.all()[0]!.order?.state).toBe('accepted');
  });
  it('a request that failed without a response becomes Unknown and is not resent; a late authoritative event resolves it', () => {
    const s = new OrderStore();
    s.addSending({ commandId: 'aaaaaaaa-0000-4000-8000-000000000001', account: 'SIM-001', side: 'buy', price: '99.75', nowMs: 5 });
    s.markUnknownLocal('aaaaaaaa-0000-4000-8000-000000000001', 'no response');
    expect(s.all()[0]!.local).toBe('unknown');
    s.applyOrder(mk('accepted', 2, { late: true }));
    expect(s.all()[0]!.order?.late).toBe(true);
  });
  it('an authoritative order is never downgraded by a late local failure', () => {
    const s = new OrderStore();
    s.applyOrder(mk('accepted', 2));
    s.markUnknownLocal('aaaaaaaa-0000-4000-8000-000000000001', 'x');
    expect(s.all()[0]!.order?.state).toBe('accepted');
    expect(s.all()[0]!.local).toBeUndefined();
  });
  it('snapshot replaces authoritative orders and keeps local placeholders', () => {
    const s = new OrderStore();
    s.applyOrder(mk('accepted', 2));
    s.addSending({ commandId: 'bbbbbbbb-0000-4000-8000-000000000002', account: 'SIM-001', side: 'sell', price: '1.00', nowMs: 9 });
    s.applySnapshot([]);
    expect(s.all().map((v) => v.local)).toEqual(['sending']);
  });
});

describe('candle aggregation', () => {
  const q = (bid: string, ms: number) => ({ symbol: 'SYN', bid, ask: bid, ts_event: ms * 1e6 });
  it('aggregates bids into 5 s candles', () => {
    const a = new CandleAggregator();
    a.push(q('100.00', 1_000_000)); a.push(q('100.50', 1_001_000)); a.push(q('99.75', 1_002_000)); a.push(q('100.25', 1_004_999));
    a.push(q('101.00', 1_005_000));
    expect(a.candles).toEqual([
      { time: 1_000_000, open: 100, high: 100.5, low: 99.75, close: 100.25 },
      { time: 1_005_000, open: 101, high: 101, low: 101, close: 101 },
    ]);
  });
  it('ignores a quote older than the current candle', () => {
    const a = new CandleAggregator();
    a.push(q('100.00', 1_005_000));
    expect(a.push(q('90.00', 1_000_000))).toBeNull();
    expect(a.candles).toHaveLength(1);
  });
});
