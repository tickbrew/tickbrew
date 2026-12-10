import { describe, expect, it } from 'vitest';
import { displayFor, formatTs, UNKNOWN_TEXT } from '../src/display.ts';
import type { Order, OrderView } from '../src/model.ts';

function order(state: Order['state'], extra: Partial<Order> = {}): OrderView {
  const o: Order = {
    command_id: 'c1', account: 'SIM-001', symbol: 'SYN', side: 'buy', order_type: 'limit', quantity: '1', price: '99.75',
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
    const d = displayFor(order('filled', { fill: { price: '99.75', quantity: '1', ts_event: 1765000000500000000 } }));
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
    expect(displayFor(order('filled', { late: true, fill: { price: '1', quantity: '1', ts_event: 1 } })).late).toBe(true);
    expect(displayFor(order('accepted')).late).toBe(false);
  });
  it('uses the history timestamp of the last entry', () => {
    expect(displayFor(order('accepted')).tsNs).toBe(1765000000250000000);
    expect(formatTs(1765000000250000000)).toBe('05:46:40.250');
  });
});
