import { afterEach, describe, expect, it, vi } from 'vitest';
import * as api from '../src/api.ts';
import { displayFor } from '../src/display.ts';
import { uuidV4 } from '../src/gesture.ts';
import type { Order } from '../src/model.ts';
import { OrderStore } from '../src/store.ts';

afterEach(() => vi.unstubAllGlobals());

describe('watch close (finding 1)', () => {
  it('delivers nothing after close(), even for frames already in flight', () => {
    const sockets: Array<{ onmessage?: ((e: { data: string }) => void) | null; onclose?: unknown; close: () => void }> = [];
    class FakeWS { onmessage: ((e: { data: string }) => void) | null = null; onclose: unknown = null; close = vi.fn(); constructor(_url: string, _protos: string[]) { sockets.push(this); } }
    vi.stubGlobal('WebSocket', FakeWS);
    const got: unknown[] = [];
    const closed: unknown[] = [];
    const close = api.watch({ serverUrl: 'http://h:1', token: 'dev-alice' }, 'adapter:/sim/TickBrew/sim/SIM-001/orders', { onMessage: (m) => got.push(m), onClosed: (i) => closed.push(i) });
    const ws = sockets[0]!;
    const handler = ws.onmessage!; // a frame the browser already queued for the old handler
    handler({ data: JSON.stringify({ type: 'snapshot', orders: [] }) });
    expect(got).toHaveLength(1);
    close();
    handler({ data: JSON.stringify({ type: 'order_update', order: {} }) });
    expect(got).toHaveLength(1);
    expect(ws.onmessage).toBeNull();
    expect(ws.onclose).toBeNull();
    expect(closed).toHaveLength(0);
  });
});

describe('client-side Unknown resolved later keeps a late mark (finding 4)', () => {
  const o = (state: Order['state']): Order => ({ command_id: 'aaaaaaaa-0000-4000-8000-000000000001', path: 'adapter:/sim/TickBrew/sim/SIM-001', symbol: 'SYN', side: 'buy', order_type: 'limit',
    quantity: '1', price: '99.75', state, late: false, history: [{ state, ts_event: 1 }] });
  it('shows late although the server did not set late', () => {
    const s = new OrderStore();
    s.addSending({ commandId: 'aaaaaaaa-0000-4000-8000-000000000001', account: 'SIM-001', side: 'buy', price: '99.75', nowMs: 1 });
    s.markUnknownLocal('aaaaaaaa-0000-4000-8000-000000000001', 'no response');
    s.applyOrder(o('accepted'));
    expect(displayFor(s.all()[0]!)).toMatchObject({ label: 'Accepted', late: true });
  });
  it('a normal order has no late mark', () => {
    const s = new OrderStore();
    s.addSending({ commandId: 'aaaaaaaa-0000-4000-8000-000000000001', account: 'SIM-001', side: 'buy', price: '99.75', nowMs: 1 });
    s.applyOrder(o('forwarded'));
    expect(displayFor(s.all()[0]!).late).toBe(false);
  });
  it('an empty snapshot clears authoritative orders and emits once', () => {
    const s = new OrderStore();
    s.applyOrder(o('accepted'));
    let n = 0; s.onChange(() => n++);
    s.applySnapshot([]);
    expect(s.all()).toHaveLength(0);
    expect(n).toBe(1);
  });
});

describe('uuid fallback (finding 5)', () => {
  it('uses randomUUID when present', () => {
    expect(uuidV4({ randomUUID: () => 'x', getRandomValues: ((a: Uint8Array) => a) as never })).toBe('x');
  });
  it('builds an RFC 4122 v4 UUID from getRandomValues when randomUUID is unavailable (plain-HTTP origin)', () => {
    const c = { getRandomValues: ((a: Uint8Array) => { a.fill(0xff); return a; }) as never };
    expect(uuidV4(c)).toBe('ffffffff-ffff-4fff-bfff-ffffffffffff');
    const real = uuidV4({ getRandomValues: crypto.getRandomValues.bind(crypto) });
    expect(real).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    expect(uuidV4({ getRandomValues: crypto.getRandomValues.bind(crypto) })).not.toBe(real);
  });
});

describe('409 conflict is shown as Refused (finding 6)', () => {
  it('submitOrder reports the contract error and the display is red Refused', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(JSON.stringify({ error: { code: 'conflict', message: 'command_id already used' } }), { status: 409 })));
    const r = await api.submitOrder({ serverUrl: 'http://h:1', token: 't' }, { commandId: 'c', account: 'SIM-002', instrument: 'cfd/SYN', side: 'buy', price: '1.00' });
    expect(r).toMatchObject({ kind: 'response', status: 409, errorCode: 'conflict' });
    const s = new OrderStore();
    s.addSending({ commandId: 'c', account: 'SIM-002', side: 'buy', price: '1.00', nowMs: 1 });
    if (r.kind === 'response') s.markRefusedLocal('c', `HTTP ${r.status} ${r.errorCode}: ${r.errorMessage}`);
    expect(displayFor(s.all()[0]!)).toMatchObject({ label: 'Refused', tone: 'terminal-red', reason: 'HTTP 409 conflict: command_id already used' });
  });
});
