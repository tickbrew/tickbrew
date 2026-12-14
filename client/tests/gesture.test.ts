import { afterEach, describe, expect, it, vi } from 'vitest';
import * as api from '../src/api.ts';
import { MenuSession, submitBody, type SubmitIntent } from '../src/gesture.ts';

afterEach(() => vi.unstubAllGlobals());

describe('one gesture, one request', () => {
  it('snaps the price and labels both menu items', () => {
    const s = new MenuSession('adapter:/sim/TickBrew/sim/SIM-001', 'cfd/SYN', 100.8, () => {});
    expect(s.price).toBe('100.75');
    expect(s.labelFor('buy')).toBe('Buy limit 1 @ 100.75');
    expect(s.labelFor('sell')).toBe('Sell limit 1 @ 100.75');
  });
  it('one menu choice issues exactly one submit with a fresh command_id', () => {
    const calls: SubmitIntent[] = [];
    const s = new MenuSession('adapter:/sim/TickBrew/sim/SIM-001', 'cfd/SYN', 100.8, (i) => calls.push(i));
    expect(s.choose('buy')).toBe(true);
    expect(calls).toHaveLength(1);
    expect(calls[0]).toMatchObject({ account: 'adapter:/sim/TickBrew/sim/SIM-001', instrument: 'cfd/SYN', side: 'buy', price: '100.75' });
    expect(calls[0]!.commandId).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  });
  it('a double click, or a second choice from the same menu, issues nothing more', () => {
    const calls: SubmitIntent[] = [];
    const s = new MenuSession('adapter:/sim/TickBrew/sim/SIM-001', 'cfd/SYN', 100.8, (i) => calls.push(i));
    s.choose('buy');
    expect(s.choose('buy')).toBe(false);
    expect(s.choose('sell')).toBe(false);
    expect(calls).toHaveLength(1);
  });
  it('the side comes only from the menu choice, never from the price', () => {
    for (const price of [50, 100, 500]) {
      const c: SubmitIntent[] = [];
      new MenuSession('adapter:/sim/TickBrew/sim/SIM-001', 'cfd/SYN', price, (i) => c.push(i)).choose('sell');
      const d: SubmitIntent[] = [];
      new MenuSession('adapter:/sim/TickBrew/sim/SIM-001', 'cfd/SYN', price, (i) => d.push(i)).choose('buy');
      expect(c[0]!.side).toBe('sell');
      expect(d[0]!.side).toBe('buy');
    }
  });
  it('two gestures get two different command ids', () => {
    const ids = new Set<string>();
    for (let i = 0; i < 2; i++) new MenuSession('adapter:/sim/TickBrew/sim/SIM-001', 'cfd/SYN', 100, (x) => ids.add(x.commandId)).choose('buy');
    expect(ids.size).toBe(2);
  });
  it('the body follows the contract, with the price as a decimal string', () => {
    expect(submitBody({ commandId: 'abc', account: 'adapter:/sim/TickBrew/sim/SIM-001', instrument: 'cfd/SYN', side: 'buy', price: '99.75' })).toEqual({
      op: 'submit', command_id: 'abc', instrument: 'cfd/SYN', side: 'buy', order_type: 'limit', quantity: '1', price: '99.75' });
  });

  it('never sends a v1 symbol field; the instrument stays percent-encoded as delivered', () => {
    const b = submitBody({ commandId: 'abc', account: 'adapter:/x/y/z/1', instrument: 'currency_pair/BTC%2FUSD', side: 'sell', price: '1.00' });
    expect(b).not.toHaveProperty('symbol');
    expect(b['instrument']).toBe('currency_pair/BTC%2FUSD');
  });
  it('uses the tick it was given instead of the 0.25 default', () => {
    const s = new MenuSession('adapter:/x/y/z/1', 'cfd/ABC', 100.8, () => {}, () => 'id', 1);
    expect(s.price).toBe('100.80');
  });

  it('submitOrder makes exactly one fetch with the bearer header, and never retries a failure', async () => {
    const fetchMock = vi.fn().mockRejectedValue(new TypeError('network down'));
    vi.stubGlobal('fetch', fetchMock);
    const r = await api.submitOrder({ serverUrl: 'http://h:1', token: 'dev-alice' },
      { commandId: 'c', account: 'adapter:/sim/TickBrew/sim/SIM-001', instrument: 'cfd/SYN', side: 'buy', price: '99.75' });
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0]!;
    expect(url).toBe('http://h:1/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders');
    expect(init.method).toBe('POST');
    expect(init.headers.Authorization).toBe('Bearer dev-alice');
    expect(r).toMatchObject({ kind: 'no_response' });
  });
  it('a 5xx or 4xx response is not retried either', async () => {
    const fetchMock = vi.fn().mockResolvedValue(new Response(JSON.stringify({ error: { code: 'engine_unavailable', message: 'x' } }), { status: 503 }));
    vi.stubGlobal('fetch', fetchMock);
    const r = await api.submitOrder({ serverUrl: 'http://h:1', token: 't' }, { commandId: 'c', account: 'adapter:/sim/TickBrew/sim/SIM-001', instrument: 'cfd/SYN', side: 'sell', price: '1.00' });
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(r).toMatchObject({ kind: 'response', status: 503, errorCode: 'engine_unavailable' });
  });
  it('a 2xx without a readable order, or a non-contract error page, leaves the outcome unknown', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValueOnce(new Response('{', { status: 202 })).mockResolvedValueOnce(new Response('<html>', { status: 502 })));
    const intent = { commandId: 'c', account: 'adapter:/sim/TickBrew/sim/SIM-001', instrument: 'cfd/SYN', side: 'buy' as const, price: '1.00' };
    expect(await api.submitOrder({ serverUrl: 'http://h:1', token: 't' }, intent)).toMatchObject({ kind: 'no_response', reason: 'unusable response (HTTP 202)' });
    expect(await api.submitOrder({ serverUrl: 'http://h:1', token: 't' }, intent)).toMatchObject({ kind: 'no_response', reason: 'unusable response (HTTP 502)' });
  });
  it('websockets use the subprotocols, never a query token', () => {
    expect(api.wsProtocols('dev-bob')).toEqual(['tickbrew.v1', 'bearer.dev-bob']);
    expect(api.authHeaders('dev-bob')).toEqual({ Authorization: 'Bearer dev-bob' });
  });
});
