import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { MockGateway } from '../mock/gateway.ts';

let g: MockGateway; let base: string;
beforeAll(async () => { g = new MockGateway({ stepDelayMs: 20 }); base = `http://127.0.0.1:${await g.listen()}`; });
afterAll(async () => { await g.close(); });

const SIM1 = 'adapter/sim/TickBrew/sim/SIM-001', SIM2 = 'adapter/sim/TickBrew/sim/SIM-002';
const CT = 'adapter/cTrader/Fusion%20Markets/demo/10161651';
const auth = (u: string) => ({ headers: { Authorization: `Bearer ${u}` } });
const ID = '11111111-2222-4333-8444-555555555555';
const body = (o: object = {}) => ({ op: 'submit', command_id: ID, instrument: 'cfd/SYN', side: 'buy', order_type: 'limit', quantity: '1', price: '99.75', ...o });
const post = (acct: string, token: string, b: object) => fetch(`${base}/v1/ns/${acct}/orders`, { method: 'POST', headers: { Authorization: `Bearer ${token}` }, body: JSON.stringify(b) });
const reset = async (scenario = 'manual') => { await fetch(`${base}/__mock/reset`, { method: 'POST' }); await fetch(`${base}/__mock/scenario`, { method: 'POST', body: JSON.stringify({ name: scenario }) }); };

describe('mock Gateway follows the contract', () => {
  it('rejects bad types and values with 400 invalid', async () => {
    await reset();
    for (const bad of [{ price: 99.75 }, { quantity: 1 }, { side: 'hold' }, { instrument: 'cfd/XYZ' }, { symbol: 'SYN' }, { order_type: 'market' }, { price: 'abc' }, { command_id: 'nope' },
      { price: '99.755' }, { price: '99.80' }, { price: '0' }, { quantity: '1.5' }, { quantity: '0' }]) {
      const r = await post(SIM1, 'dev-alice', body(bad));
      expect(r.status, JSON.stringify(bad)).toBe(400);
      expect((await r.json()).error.code).toBe('invalid');
    }
    expect(g.submitLog.length).toBeGreaterThan(0);
    expect(await (await fetch(`${base}/__mock/orders`)).json()).toEqual({ orders: [] });
  });
  it('accepts trailing zeros that are still valid multiples', async () => {
    await reset();
    const r = await post(SIM1, 'dev-alice', body({ price: '99.750', quantity: '1.0' }));
    expect(r.status).toBe(202);
  });
  it('reports oms and currency on an account, like the real Gateway', async () => {
    const r = await fetch(`${base}/v1/ns/${SIM1}`, { headers: { Authorization: 'Bearer dev-alice' } });
    expect(await r.json()).toMatchObject({ path: 'adapter:/sim/TickBrew/sim/SIM-001', adapter: 'sim', broker: 'TickBrew', environment: 'sim', account: 'SIM-001', owner: 'alice', oms: 'netting', currency: 'USD' });
  });
  it('authorizes before looking the account up: an unknown id is 403 like another user\'s account', async () => {
    await reset();
    const h = { headers: { Authorization: 'Bearer dev-bob' } };
    for (const id of [SIM1, 'adapter/sim/TickBrew/sim/NOPE-999']) {
      const r = await fetch(`${base}/v1/ns/${id}`, h);
      expect([id, r.status, (await r.json()).error.code]).toEqual([id, 403, 'forbidden']);
      const p = await post(id, 'dev-bob', {});
      expect([id, p.status]).toEqual([id, 403]);
    }
    const w = new WebSocket(`${base.replace('http', 'ws')}/v1/ns/adapter/sim/TickBrew/sim/NOPE-999/orders`, ['tickbrew.v1', 'bearer.dev-bob']);
    const status = await new Promise<number>((res) => { w.on('unexpected-response', (_q, r) => res(r.statusCode ?? 0)); w.on('open', () => res(0)); });
    expect(status).toBe(403);
  });
  it('same account and command_id returns the existing order with 200 (case-insensitive)', async () => {
    await reset();
    const a = await post(SIM1, 'dev-alice', body());
    expect(a.status).toBe(202);
    const b = await post(SIM1, 'dev-alice', body({ command_id: ID.toUpperCase() }));
    expect(b.status).toBe(200);
    expect((await b.json()).order.command_id).toBe(ID);
    expect((await (await fetch(`${base}/__mock/orders`)).json()).orders).toHaveLength(1);
  });
  it('a command_id used on another account is 409 conflict, leaks nothing and is not forwarded', async () => {
    await reset();
    await post(SIM1, 'dev-alice', body());
    const r = await post(SIM2, 'dev-bob', body({ price: '50.00' }));
    expect(r.status).toBe(409);
    const j = await r.json();
    expect(j.error.code).toBe('conflict');
    expect(JSON.stringify(j)).not.toMatch(/SIM-001|99\.75|alice/);
    expect((await (await fetch(`${base}/__mock/orders`)).json()).orders).toHaveLength(1);
  });
  it('broadcasts forwarded to watchers, and sets client_order_id only at received', async () => {
    await reset();
    const ws = new WebSocket(`${base.replace('http', 'ws')}/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders`, ['tickbrew.v1', 'bearer.dev-alice']);
    const msgs: Array<{ type: string; order?: { state: string; client_order_id: string | null } }> = [];
    ws.on('message', (d) => msgs.push(JSON.parse(String(d))));
    await new Promise((r) => ws.once('open', r));
    await post(SIM1, 'dev-alice', body());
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

  describe('v2 surface', () => {
    const get = (p: string, u = 'dev-alice') => fetch(`${base}/v1/ns/${p}`, auth(u));
    it('v1 paths are gone', async () => {
      for (const p of ['accounts', 'accounts/SIM-001/orders', 'market/SYN/quotes']) expect((await get(p)).status, p).toBe(404);
    });
    it('search lists only readable accounts, ranked, filtered and limited', async () => {
      const a = await (await get('search?kind=account')).json();
      expect(a.results.map((r: { path: string }) => r.path)).toEqual(['adapter:/cTrader/Fusion%20Markets/demo/10161651', 'adapter:/sim/TickBrew/sim/SIM-001']);
      expect(a.results[0]).toMatchObject({ kind: 'account', title: '10161651', adapter: 'cTrader', broker: 'Fusion Markets', environment: 'demo' });
      const b = await (await get('search?kind=account', 'dev-bob')).json();
      expect(b.results.map((r: { path: string }) => r.path)).toEqual(['adapter:/sim/TickBrew/sim/SIM-002']);
      const i = await (await get('search?kind=instrument&q=usd&adapter=cTrader&environment=demo')).json();
      expect(i.results.map((r: { title: string }) => r.title)).toEqual(['EURUSD — Euro vs US Dollar', 'GBPUSD — British Pound vs US Dollar']);
      expect(i.truncated).toBe(false);
      const l = await (await get('search?kind=instrument&limit=1')).json();
      expect(l.results).toHaveLength(1);
      expect(l.truncated).toBe(true);
      expect((await get('search?kind=instrument&limit=0')).status).toBe(400);
    });
    it('quotes of the cTrader-like instrument have 5 digits and no sizes; sim quotes have sizes', async () => {
      const q = await (await get(`${CT}/instruments/cfd/EURUSD/quotes`)).json();
      expect(q.path).toBe('adapter:/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD');
      expect(q.bid).toMatch(/^1\.\d{5}$/);
      expect(q).not.toHaveProperty('bid_size');
      expect(q).not.toHaveProperty('ask_size');
      const s = await (await get(`${SIM1}/instruments/cfd/SYN/quotes`)).json();
      expect(s).toMatchObject({ bid_size: '10', ask_size: '10' });
    });
    it('an instrument entry carries tick_size, and a foreign or unknown account is 403 alike', async () => {
      expect(await (await get(`${SIM1}/instruments/cfd/SYN`)).json()).toMatchObject({ symbol: 'SYN', kind: 'cfd', tick_size: '0.25', price_precision: 2 });
      expect(await (await get(`${CT}/instruments/cfd/EURUSD`)).json()).toMatchObject({ tick_size: '0.00001', price_precision: 5 });
      expect((await get(`${CT}/instruments/cfd/EURUSD/quotes`, 'dev-bob')).status).toBe(403);
      expect((await get('adapter/nope/x/y/1/instruments/cfd/X/quotes')).status).toBe(403);
    });
    it('a quote watch of a foreign account is refused, and one of a readable instrument opens', async () => {
      const open = (p: string, u: string) => new Promise<string>((res) => {
        const ws = new WebSocket(`${base.replace('http', 'ws')}/v1/ns/${p}`, ['tickbrew.v1', `bearer.${u}`]);
        ws.on('message', (d) => { res(String(d)); ws.close(); });
        ws.on('unexpected-response', (_r, resp) => res(`HTTP ${resp.statusCode}`));
        ws.on('error', () => {});
      });
      expect(await open(`${CT}/instruments/cfd/EURUSD/quotes`, 'dev-bob')).toBe('HTTP 403');
      expect(JSON.parse(await open(`${CT}/instruments/cfd/EURUSD/quotes`, 'dev-alice'))).toMatchObject({ type: 'quote', path: 'adapter:/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD' });
    });
  });

  describe('strictness like the real Gateway', () => {
    const h = { headers: { Authorization: 'Bearer dev-alice' } };
    it('rejects a limit that is not plain digits', async () => {
      for (const l of ['1e2', '0x10', '1.0', '+5', '%205', '5%20', '-1', '']) {
        expect((await fetch(`${base}/v1/ns/search?kind=instrument&limit=${l}`, h)).status, `limit=${l}`).toBe(400);
      }
      expect((await fetch(`${base}/v1/ns/search?kind=instrument&limit=5`, h)).status).toBe(200);
    });
    it('rejects a trailing slash everywhere, 400 invalid', async () => {
      for (const p of ['search/', `${SIM1}/orders/`, `${SIM1}/`]) {
        const r = await fetch(`${base}/v1/ns/${p}`, h);
        expect(r.status, p).toBe(400);
        expect((await r.json()).error.code).toBe('invalid');
      }
    });
    it('rejects a ?token= query parameter on HTTP', async () => {
      expect((await fetch(`${base}/v1/ns/search?kind=account&token=dev-alice`, h)).status).toBe(400);
    });
    it('answers grant and revoke with the path and the grants', async () => {
      await reset();
      const ex = (b: object) => fetch(`${base}/v1/ns/${SIM1}`, { method: 'POST', headers: h.headers, body: JSON.stringify(b) });
      expect(await (await ex({ op: 'grant', user: 'bob', rights: ['read'] })).json()).toEqual({ path: 'adapter:/sim/TickBrew/sim/SIM-001', grants: [{ user: 'bob', rights: ['read'] }] });
      expect(await (await ex({ op: 'revoke', user: 'bob' })).json()).toEqual({ path: 'adapter:/sim/TickBrew/sim/SIM-001', grants: [] });
    });
  });

  describe('rename control', () => {
    it('closes the watches of the old name with renamed + 4410 and serves the account under the new name only', async () => {
      await reset();
      const NEW = 'adapter:/sim/TickBrew/sim/SIM-777';
      const ws = new WebSocket(`${base.replace('http', 'ws')}/v1/ns/${SIM1}/orders`, ['tickbrew.v1', 'bearer.dev-alice']);
      const seen: string[] = [];
      ws.on('message', (d) => seen.push(String(d)));
      const closed = new Promise<number>((res) => ws.on('close', (code) => res(code)));
      await new Promise((r) => ws.on('open', r));
      await fetch(`${base}/__mock/rename`, { method: 'POST', body: JSON.stringify({ account: 'adapter:/sim/TickBrew/sim/SIM-001', to: NEW }) });
      expect(await closed).toBe(4410);
      expect(seen.map((m) => JSON.parse(m))).toContainEqual({ type: 'closed', reason: 'renamed', path: NEW });
      const h = { headers: { Authorization: 'Bearer dev-alice' } };
      expect((await fetch(`${base}/v1/ns/${SIM1}`, h)).status).toBe(403);
      expect((await fetch(`${base}/v1/ns/adapter/sim/TickBrew/sim/SIM-777`, h)).status).toBe(200);
      const a = await (await fetch(`${base}/v1/ns/search?kind=account`, h)).json();
      expect(a.results.map((r: { path: string }) => r.path)).toContain(NEW);
      expect(a.results.map((r: { path: string }) => r.path)).not.toContain('adapter:/sim/TickBrew/sim/SIM-001');
      await fetch(`${base}/__mock/reset`, { method: 'POST' }); // the original names return
      expect((await fetch(`${base}/v1/ns/${SIM1}`, h)).status).toBe(200);
    });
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
      await post(SIM1, 'dev-alice', body({ quantity: '1' }));
      const r = await adv({ state: 'partially_filled', fills: [{ price: '99.75', quantity: '0.1', ts_event: 1 }, { price: '99.75', quantity: '0.2', ts_event: 2 }] });
      expect(r.order.filled_quantity).toBe('0.3');
    });
    it('accepts null price and trigger_price on advance', async () => {
      await reset();
      await post(SIM1, 'dev-alice', body());
      const r = await adv({ state: 'accepted', order_type: 'market', price: null, trigger_price: null });
      expect(r.order).toMatchObject({ order_type: 'market', price: null, trigger_price: null });
    });
    it('applies the advanced price before building the default fill', async () => {
      await reset();
      await post(SIM1, 'dev-alice', body());
      const r = await adv({ state: 'filled', price: '101.00' });
      expect(r.order.fills[0].price).toBe('101.00');
      expect(r.order.avg_px ?? '101.00').toBe('101.00');
    });
  });
});
