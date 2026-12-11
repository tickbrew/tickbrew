import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { MockGateway } from '../mock/gateway.ts';

let g: MockGateway; let base: string;
beforeAll(async () => { g = new MockGateway({ stepDelayMs: 20 }); base = `http://127.0.0.1:${await g.listen()}`; });
afterAll(async () => { await g.close(); });

const ID = '11111111-2222-4333-8444-555555555555';
const body = (o: object = {}) => ({ op: 'submit', command_id: ID, symbol: 'SYN', side: 'buy', order_type: 'limit', quantity: '1', price: '99.75', ...o });
const post = (acct: string, token: string, b: object) => fetch(`${base}/v1/ns/accounts/${acct}/orders`, { method: 'POST', headers: { Authorization: `Bearer ${token}` }, body: JSON.stringify(b) });
const reset = async (scenario = 'manual') => { await fetch(`${base}/__mock/reset`, { method: 'POST' }); await fetch(`${base}/__mock/scenario`, { method: 'POST', body: JSON.stringify({ name: scenario }) }); };

describe('mock Gateway follows the contract', () => {
  it('rejects bad types and values with 400 invalid', async () => {
    await reset();
    for (const bad of [{ price: 99.75 }, { quantity: 1 }, { side: 'hold' }, { symbol: 'XYZ' }, { order_type: 'market' }, { price: 'abc' }, { command_id: 'nope' },
      { price: '99.755' }, { price: '99.80' }, { price: '0' }, { quantity: '1.5' }, { quantity: '0' }]) {
      const r = await post('SIM-001', 'dev-alice', body(bad));
      expect(r.status, JSON.stringify(bad)).toBe(400);
      expect((await r.json()).error.code).toBe('invalid');
    }
    expect(g.submitLog.length).toBeGreaterThan(0);
    expect(await (await fetch(`${base}/__mock/orders`)).json()).toEqual({ orders: [] });
  });
  it('accepts trailing zeros that are still valid multiples', async () => {
    await reset();
    const r = await post('SIM-001', 'dev-alice', body({ price: '99.750', quantity: '1.0' }));
    expect(r.status).toBe(202);
  });
  it('reports oms and currency on an account, like the real Gateway', async () => {
    const r = await fetch(`${base}/v1/ns/accounts/SIM-001`, { headers: { Authorization: 'Bearer dev-alice' } });
    expect(await r.json()).toMatchObject({ account: 'SIM-001', owner: 'alice', oms: 'netting', currency: 'USD' });
  });
  it('authorizes before looking the account up: an unknown id is 403 like another user\'s account', async () => {
    await reset();
    const h = { headers: { Authorization: 'Bearer dev-bob' } };
    for (const id of ['SIM-001', 'NOPE-999']) {
      const r = await fetch(`${base}/v1/ns/accounts/${id}`, h);
      expect([id, r.status, (await r.json()).error.code]).toEqual([id, 403, 'forbidden']);
      const p = await post(id, 'dev-bob', {});
      expect([id, p.status]).toEqual([id, 403]);
    }
    const w = new WebSocket(`${base.replace('http', 'ws')}/v1/ns/accounts/NOPE-999/orders`, ['tickbrew.v1', 'bearer.dev-bob']);
    const status = await new Promise<number>((res) => { w.on('unexpected-response', (_q, r) => res(r.statusCode ?? 0)); w.on('open', () => res(0)); });
    expect(status).toBe(403);
  });
  it('same account and command_id returns the existing order with 200 (case-insensitive)', async () => {
    await reset();
    const a = await post('SIM-001', 'dev-alice', body());
    expect(a.status).toBe(202);
    const b = await post('SIM-001', 'dev-alice', body({ command_id: ID.toUpperCase() }));
    expect(b.status).toBe(200);
    expect((await b.json()).order.command_id).toBe(ID);
    expect((await (await fetch(`${base}/__mock/orders`)).json()).orders).toHaveLength(1);
  });
  it('a command_id used on another account is 409 conflict, leaks nothing and is not forwarded', async () => {
    await reset();
    await post('SIM-001', 'dev-alice', body());
    const r = await post('SIM-002', 'dev-bob', body({ price: '50.00' }));
    expect(r.status).toBe(409);
    const j = await r.json();
    expect(j.error.code).toBe('conflict');
    expect(JSON.stringify(j)).not.toMatch(/SIM-001|99\.75|alice/);
    expect((await (await fetch(`${base}/__mock/orders`)).json()).orders).toHaveLength(1);
  });
  it('broadcasts forwarded to watchers, and sets client_order_id only at received', async () => {
    await reset();
    const ws = new WebSocket(`${base.replace('http', 'ws')}/v1/ns/accounts/SIM-001/orders`, ['tickbrew.v1', 'bearer.dev-alice']);
    const msgs: Array<{ type: string; order?: { state: string; client_order_id: string | null } }> = [];
    ws.on('message', (d) => msgs.push(JSON.parse(String(d))));
    await new Promise((r) => ws.once('open', r));
    await post('SIM-001', 'dev-alice', body());
    await new Promise((r) => setTimeout(r, 100));
    const fwd = msgs.find((m) => m.type === 'order_update');
    expect(fwd?.order).toMatchObject({ state: 'forwarded', client_order_id: null });
    await fetch(`${base}/__mock/advance`, { method: 'POST', body: JSON.stringify({ state: 'received' }) });
    await new Promise((r) => setTimeout(r, 100));
    const rec = msgs.filter((m) => m.type === 'order_update').pop();
    expect(rec?.order?.state).toBe('received');
    expect(rec?.order?.client_order_id).toMatch(/^O-/);
    ws.close();
  });

  describe('control endpoints', () => {
    const adv = (b: object) => fetch(`${base}/__mock/advance`, { method: 'POST', body: JSON.stringify(b) }).then((r) => r.json());
    it('reset restores stepDelayMs to its constructor value', async () => {
      await fetch(`${base}/__mock/scenario`, { method: 'POST', body: JSON.stringify({ name: 'manual', stepDelayMs: 999 }) });
      expect(g.stepDelayMs).toBe(999);
      await fetch(`${base}/__mock/reset`, { method: 'POST' });
      expect(g.stepDelayMs).toBe(20);
    });
    it('sums fractional fill quantities exactly', async () => {
      await reset();
      await post('SIM-001', 'dev-alice', body({ quantity: '1' }));
      const r = await adv({ state: 'partially_filled', fills: [{ price: '99.75', quantity: '0.1', ts_event: 1 }, { price: '99.75', quantity: '0.2', ts_event: 2 }] });
      expect(r.order.filled_quantity).toBe('0.3');
    });
    it('accepts null price and trigger_price on advance', async () => {
      await reset();
      await post('SIM-001', 'dev-alice', body());
      const r = await adv({ state: 'accepted', order_type: 'market', price: null, trigger_price: null });
      expect(r.order).toMatchObject({ order_type: 'market', price: null, trigger_price: null });
    });
    it('applies the advanced price before building the default fill', async () => {
      await reset();
      await post('SIM-001', 'dev-alice', body());
      const r = await adv({ state: 'filled', price: '101.00' });
      expect(r.order.fills[0].price).toBe('101.00');
      expect(r.order.avg_px ?? '101.00').toBe('101.00');
    });
  });
});
