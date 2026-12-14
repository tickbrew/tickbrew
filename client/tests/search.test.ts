import { afterEach, describe, expect, it, vi } from 'vitest';
import * as api from '../src/api.ts';

afterEach(() => vi.unstubAllGlobals());
const cfg = { serverUrl: 'http://h:1', token: 'dev-alice' };
const reply = (body: unknown, status = 200) => vi.fn().mockResolvedValue(new Response(JSON.stringify(body), { status }));

describe('search:', () => {
  it('lists accounts with search:?kind=account and the bearer header', async () => {
    const f = reply({ results: [{ path: 'adapter:/sim/TickBrew/sim/SIM-001', kind: 'account', title: 'SIM-001', adapter: 'sim', broker: 'TickBrew', environment: 'sim' }], truncated: false });
    vi.stubGlobal('fetch', f);
    const r = await api.searchAccounts(cfg);
    expect(f).toHaveBeenCalledTimes(1);
    const [url, init] = f.mock.calls[0]!;
    expect(url).toBe('http://h:1/v1/ns/search?kind=account');
    expect(init.headers.Authorization).toBe('Bearer dev-alice');
    expect(r.map((x) => x.path)).toEqual(['adapter:/sim/TickBrew/sim/SIM-001']);
  });
  it('searches instruments with the typed text and the account filters, all percent-encoded', async () => {
    const f = reply({ results: [], truncated: false });
    vi.stubGlobal('fetch', f);
    await api.searchInstruments(cfg, { q: 'btc/usd €', adapter: 'cTrader', environment: 'demo', limit: 20 });
    expect(f.mock.calls[0]![0]).toBe('http://h:1/v1/ns/search?kind=instrument&q=btc%2Fusd%20%E2%82%AC&adapter=cTrader&environment=demo&limit=20');
  });
  it('returns the results with the truncated flag', async () => {
    vi.stubGlobal('fetch', reply({ results: [{ path: 'p', kind: 'instrument', title: 't' }], truncated: true }));
    expect(await api.searchInstruments(cfg, { q: 'x' })).toEqual({ results: [{ path: 'p', kind: 'instrument', title: 't' }], truncated: true });
    vi.stubGlobal('fetch', reply({ results: [] }));
    expect((await api.searchInstruments(cfg, { q: 'x' })).truncated).toBe(false);
  });
  it('omits the filters it was not given', async () => {
    const f = reply({ results: [] });
    vi.stubGlobal('fetch', f);
    await api.searchInstruments(cfg, { q: '' });
    expect(f.mock.calls[0]![0]).toBe('http://h:1/v1/ns/search?kind=instrument');
  });
  it('fails on an HTTP error', async () => {
    vi.stubGlobal('fetch', reply({ error: { code: 'invalid', message: 'x' } }, 400));
    await expect(api.searchInstruments(cfg, { q: 'x' })).rejects.toThrow('search: HTTP 400');
  });
});

describe('instrument reads', () => {
  it('reads the last quote of an instrument by its canonical name; 404 is "no quote yet"', async () => {
    const f = vi.fn()
      .mockResolvedValueOnce(new Response(JSON.stringify({ path: 'p', bid: '1.08500', ask: '1.08510', ts_event: 5 }), { status: 200 }))
      .mockResolvedValueOnce(new Response(JSON.stringify({ error: { code: 'not_found', message: 'x' } }), { status: 404 }));
    vi.stubGlobal('fetch', f);
    const inst = 'adapter:/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD';
    expect(await api.readLastQuote(cfg, inst)).toMatchObject({ bid: '1.08500' });
    expect(f.mock.calls[0]![0]).toBe('http://h:1/v1/ns/adapter/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD/quotes');
    expect(await api.readLastQuote(cfg, inst)).toBeNull();
  });
});

describe('account instruments', () => {
  it('lists an account\'s instruments in announced order from <account>/instruments', async () => {
    const f = reply({ instruments: [{ path: 'adapter:/a/b/c/1/instruments/cfd/Z', symbol: 'Z', kind: 'cfd' }, { path: 'adapter:/a/b/c/1/instruments/cfd/A', symbol: 'A', kind: 'cfd' }] });
    vi.stubGlobal('fetch', f);
    const r = await api.listInstruments(cfg, 'adapter:/a/b/c/1');
    expect(f.mock.calls[0]![0]).toBe('http://h:1/v1/ns/adapter/a/b/c/1/instruments');
    expect(r.map((i) => i.symbol)).toEqual(['Z', 'A']);
  });
  it('fails on an HTTP error', async () => {
    vi.stubGlobal('fetch', reply({ error: { code: 'forbidden', message: 'x' } }, 403));
    await expect(api.listInstruments(cfg, 'adapter:/a/b/c/1')).rejects.toThrow('instruments: HTTP 403');
  });
});

describe('watch closes', () => {
  class WS { onmessage: ((e: { data: string }) => void) | null = null; onclose: ((e: { code: number; reason: string }) => void) | null = null; close() {} constructor(_u: string, _p: string[]) { sock = this; } }
  let sock: WS;
  it('reports a renamed close with the new name from the message, and by code 4410', () => {
    vi.stubGlobal('WebSocket', WS);
    const seen: unknown[] = [];
    api.watch(cfg, 'adapter:/a/b/c/1/orders', { onMessage: () => {}, onClosed: (i) => seen.push(i) });
    sock.onmessage!({ data: JSON.stringify({ type: 'closed', reason: 'renamed', path: 'adapter:/a/b/c/2' }) });
    sock.onclose!({ code: 4410, reason: 'renamed' });
    expect(seen).toEqual([{ code: 4410, reason: 'renamed', revoked: false, renamed: { path: 'adapter:/a/b/c/2' } }]);
    api.watch(cfg, 'adapter:/a/b/c/1/orders', { onMessage: () => {}, onClosed: (i) => seen.push(i) });
    sock.onclose!({ code: 4410, reason: '' }); // the message was lost: the code alone says renamed
    expect(seen[1]).toMatchObject({ revoked: false, renamed: {} });
    expect((seen[1] as { renamed: { path?: string } }).renamed.path).toBeUndefined();
  });
});
