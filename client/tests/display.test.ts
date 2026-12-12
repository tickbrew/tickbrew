import { describe, expect, it } from 'vitest';
import { quoteReadout, displayFor, formatTs, orderLineLabel, orderSummary, UNKNOWN_TEXT } from '../src/display.ts';
import type { Order, OrderView } from '../src/model.ts';

function order(state: Order['state'], extra: Partial<Order> = {}): OrderView {
  const o: Order = {
    command_id: 'c1', path: 'adapter:/sim/TickBrew/sim/SIM-001', symbol: 'SYN', side: 'buy', order_type: 'limit', quantity: '1', price: '99.75',
    state, history: [{ state: 'forwarded', ts_gateway: 1765000000000000000 }, { state, ts_event: 1765000000250000000 }], ...extra,
  };
  return { command_id: 'c1', account: 'SIM-001', side: 'buy', price: '99.75', quantity: '1', order: o, localTs: 0 };
}
const local = (l: 'sending' | 'unknown' | 'refused', reason?: string): OrderView =>
  ({ command_id: 'c1', account: 'SIM-001', side: 'buy', price: '99.75', quantity: '1', local: l, localReason: reason, localTs: 1765000000000 });

describe('state to display mapping', () => {
  it('Sending is a faint dashed client-local line', () => {
    const d = displayFor(local('sending'));
    expect(d).toMatchObject({ label: 'Sending', tone: 'faint', line: 'dashed-faint', showLine: true, showMarker: false });
  });
  it.each(['forwarded', 'received', 'submitted'] as const)('%s is a dashed line', (s) => {
    const d = displayFor(order(s));
    expect(d).toMatchObject({ tone: 'pending', line: 'dashed', showLine: true, showMarker: false });
  });
  it('accepted is a solid working line', () => {
    expect(displayFor(order('accepted'))).toMatchObject({ label: 'Accepted', tone: 'working', line: 'solid', showLine: true });
  });
  it('filled removes the line and shows a marker with the fill time', () => {
    const d = displayFor(order('filled', { fills: [{ price: '99.75', quantity: '1', ts_event: 1765000000500000000 }] }));
    expect(d).toMatchObject({ label: 'Filled', showLine: false, showMarker: true, tsNs: 1765000000500000000 });
  });
  it.each(['denied', 'rejected', 'refused'] as const)('%s is red, terminal and shows the reason', (s) => {
    const d = displayFor(order(s, { reason: 'because' }));
    expect(d).toMatchObject({ tone: 'terminal-red', line: 'red', reason: 'because', showMarker: false });
  });
  it('unknown is amber with the not-resent text', () => {
    const d = displayFor(order('unknown', { unknown_reason: 'engine_link_lost' }));
    expect(d.tone).toBe('unknown');
    expect(d.line).toBe('amber');
    expect(d.reason).toContain(UNKNOWN_TEXT);
    expect(UNKNOWN_TEXT).toBe('Outcome unknown — not resent');
    expect(d.reason).toContain('engine_link_lost');
  });
  it('a request that failed without a response is Unknown with a client-side reason', () => {
    const d = displayFor(local('unknown', 'no response from server (boom)'));
    expect(d.tone).toBe('unknown');
    expect(d.reason).toContain(UNKNOWN_TEXT);
    expect(d.reason).toContain('no response from server (boom)');
  });
  it('a Gateway error response is Refused', () => {
    expect(displayFor(local('refused', 'HTTP 403 forbidden'))).toMatchObject({ label: 'Refused', tone: 'terminal-red', reason: 'HTTP 403 forbidden' });
  });
  it('late responses carry a late mark', () => {
    expect(displayFor(order('filled', { late: true, fills: [{ price: '1', quantity: '1', ts_event: 1 }] })).late).toBe(true);
    expect(displayFor(order('accepted')).late).toBe(false);
  });
  it('uses the history timestamp of the last entry', () => {
    expect(displayFor(order('accepted')).tsNs).toBe(1765000000250000000);
    expect(formatTs(1765000000250000000)).toBe('05:46:40.250');
  });
});

const f1 = { price: '99.75', quantity: '4', ts_event: 1765000000250000000, trade_id: 't1', position_id: 'p1' };
const f2 = { price: '99.50', quantity: '6', ts_event: 1765000000900000000, trade_id: 't2', position_id: 'p1' };

describe('v1 states', () => {
  it('partially_filled keeps the line, has a marker per fill and a filled/total label', () => {
    const d = displayFor(order('partially_filled', { quantity: '10', filled_quantity: '4', fills: [f1] }));
    expect(d).toMatchObject({ label: 'Partially filled 4/10', key: 'partially_filled', tone: 'working', line: 'solid', showLine: true, showMarker: true });
    expect(d.fills).toEqual([f1]);
    expect(d.reason).toBeNull();
  });
  it('partially filled then filled: one marker per fill, line gone', () => {
    const d = displayFor(order('filled', { quantity: '10', filled_quantity: '10', fills: [f1, f2] }));
    expect(d).toMatchObject({ label: 'Filled', showLine: false, showMarker: true, tsNs: f2.ts_event });
    expect(d.fills).toEqual([f1, f2]);
  });
  it('partially_filled without a filled_quantity still renders', () => {
    expect(displayFor(order('partially_filled', { quantity: '10', fills: [] })).label).toBe('Partially filled 0/10');
  });
  it.each([['pending_cancel', 'Pending cancel'], ['pending_update', 'Pending update']] as const)('%s is a working line with a pending label', (s, label) => {
    expect(displayFor(order(s))).toMatchObject({ label, key: s, tone: 'working', line: 'solid', showLine: true, showMarker: false });
  });
  it('pending_cancel after a partial fill keeps the fill markers', () => {
    const d = displayFor(order('pending_cancel', { fills: [f1] }));
    expect(d.showMarker).toBe(true);
    expect(d.fills).toHaveLength(1);
  });
  it('triggered is a working line', () => {
    expect(displayFor(order('triggered'))).toMatchObject({ label: 'Triggered', tone: 'working', line: 'solid', showLine: true });
  });
  it('canceled and expired hide the line; fills of a partially filled canceled order keep their markers', () => {
    expect(displayFor(order('canceled'))).toMatchObject({ label: 'Canceled', key: 'canceled', showLine: false, showMarker: false });
    expect(displayFor(order('expired'))).toMatchObject({ label: 'Expired', showLine: false });
    expect(displayFor(order('canceled', { fills: [f1] }))).toMatchObject({ showLine: false, showMarker: true });
  });
  it('an unknown future state string does not throw and renders neutral', () => {
    const d = displayFor(order('halted_by_venue' as never, { reason: 'x' }));
    expect(d).toMatchObject({ label: 'Halted by venue', key: 'halted_by_venue', tone: 'faint', showLine: true, showMarker: false });
  });
  it('a missing fills array is an order without fills', () => {
    expect(displayFor(order('filled')).showMarker).toBe(false);
  });
});

describe('line labels and summary by order type', () => {
  it('limit shows quantity and price', () => {
    const v = order('accepted', { price: '99.75', quantity: '2' });
    expect(orderLineLabel(v, 'Accepted', false)).toBe('Buy 2 @ 99.75 · Accepted');
    expect(orderSummary(v)).toBe('Buy limit 2 @ 99.75');
  });
  it('stop shows the trigger price', () => {
    const v = order('accepted', { order_type: 'stop', price: null, trigger_price: '100.75', quantity: '2' });
    expect(orderLineLabel(v, 'Accepted', false)).toBe('Buy 2 stop trigger 100.75 · Accepted');
    expect(orderSummary(v)).toBe('Buy stop 2 trigger 100.75');
  });
  it('stop_limit shows trigger and limit price', () => {
    const v = order('triggered', { order_type: 'stop_limit', price: '100.50', trigger_price: '100.75', quantity: '2' });
    expect(orderLineLabel(v, 'Triggered', true)).toBe('Buy 2 stop-limit trigger 100.75 limit 100.50 · Triggered (late)');
    expect(orderSummary(v)).toBe('Buy stop-limit 2 trigger 100.75 limit 100.50');
  });
  it('market shows no price', () => {
    expect(orderLineLabel(order('accepted', { order_type: 'market', price: null }), 'Accepted', false)).toBe('Buy 1 market · Accepted');
  });
  it.each(['forwarded', 'accepted', 'partially_filled', 'denied', 'rejected', 'unknown', 'triggered', 'pending_update', 'halted_by_venue'] as const)(
    'a market order has no line price, so it never shows a line in state %s', (s) => {
      const d = displayFor(order(s as Order['state'], { order_type: 'market', price: null, trigger_price: null }));
      expect(d.showLine).toBe(false);
      expect(d.line).toBe('none');
    });
  it('a limit order in the same states still shows its line', () => {
    expect(displayFor(order('accepted'))).toMatchObject({ showLine: true, line: 'solid' });
    expect(displayFor(order('denied'))).toMatchObject({ showLine: true, line: 'red' });
  });
  it('a local placeholder keeps the v0 text', () => {
    expect(orderLineLabel(local('sending'), 'Sending', false)).toBe('Buy 1 @ 99.75 · Sending');
    expect(orderSummary(local('sending'))).toBe('Buy limit 1 @ 99.75');
  });
});

describe('quote readout', () => {
  it('shows prices and sizes as delivered', () => {
    expect(quoteReadout({ bid: '99.75', ask: '100.00', bid_size: '10', ask_size: '12', ts_event: 1 }))
      .toEqual({ bid: '99.75', ask: '100.00', bidSize: '10', askSize: '12' });
  });
  it('shows a dash, never 0, for sizes a source does not give', () => {
    expect(quoteReadout({ bid: '1.08500', ask: '1.08510', ts_event: 1 })).toEqual({ bid: '1.08500', ask: '1.08510', bidSize: '—', askSize: '—' });
  });
});
