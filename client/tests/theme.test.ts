import { afterEach, describe, expect, it, vi } from 'vitest';
import { App } from '../src/app.ts';
import { themeMode, type ChartPort } from '../src/chart/port.ts';

afterEach(() => vi.unstubAllGlobals());

describe('themeMode (relative luminance of the chart background)', () => {
  it('reads Vela dark #151619 as dark and light #ffffff as light', () => {
    expect(themeMode('#151619')).toBe('dark');
    expect(themeMode('#ffffff')).toBe('light');
  });
  it('handles short hex and rgb() forms; unparsable input stays dark', () => {
    expect(themeMode('#fff')).toBe('light');
    expect(themeMode('rgb(250, 250, 250)')).toBe('light');
    expect(themeMode('#fdf6e3')).toBe('light');
    expect(themeMode('not a colour')).toBe('dark');
  });
});

class El {
  hidden = false; textContent = ''; style: Record<string, string> = {}; dataset: Record<string, string> = {};
  options: El[] = []; value = '';
  set innerHTML(_v: string) { this.options = []; }
  get innerHTML(): string { return ''; }
  appendChild(c: El): El { this.options.push(c); return c; }
  addEventListener(): void {}
  contains(): boolean { return false; }
  querySelector(): El { return new El(); }
}

function setup() {
  const els = new Map<string, El>();
  for (const id of ['server-url', 'user', 'account', 'conn', 'banner', 'menu', 'orders', 'chart', 'symbol', 'symbol-results', 'quote-symbol', 'quote-bid', 'quote-bid-size', 'quote-ask', 'quote-ask-size']) els.set(id, new El());
  els.get('user')!.value = 'dev-alice';
  const root = { dataset: {} as Record<string, string> };
  vi.stubGlobal('document', { getElementById: (id: string) => els.get(id), createElement: () => new El(), addEventListener: () => {}, documentElement: root });
  vi.stubGlobal('location', { search: '', origin: 'http://h:1' });
  vi.stubGlobal('window', { location: { origin: 'http://h:1' } });
  vi.stubGlobal('fetch', vi.fn(async () => ({ ok: true, status: 200, json: async () => ({ results: [] }) })));
  let themeCb: ((m: 'dark' | 'light') => void) | null = null;
  const chart = {
    mount() {}, onContextMenuPrice() {}, setCandles() {}, updateQuote() {}, setOrderLines() {}, setFillMarkers() {},
    onThemeChanged(cb: (m: 'dark' | 'light') => void) { themeCb = cb; },
  } as unknown as ChartPort;
  const app = new App(chart);
  app.start();
  return { els, root, app, fetchMock: globalThis.fetch as unknown as ReturnType<typeof vi.fn>, emit: (m: 'dark' | 'light') => themeCb!(m) };
}

describe('the page chrome follows the chart theme', () => {
  it('starts dark, then follows each reported change', () => {
    const { root, emit } = setup();
    expect(root.dataset['theme']).toBe('dark');
    emit('light');
    expect(root.dataset['theme']).toBe('light');
    emit('dark');
    expect(root.dataset['theme']).toBe('dark');
  });
});

describe('the Server field', () => {
  const tick = () => new Promise((r) => setTimeout(r, 0));
  async function connectWith(value: string, query = '') {
    const s = setup();
    await tick();
    s.fetchMock.mockClear();
    vi.stubGlobal('location', { search: query, origin: 'http://h:1' });
    s.els.get('server-url')!.value = value;
    // listeners are not captured by this El; reconnect through the public method path
    await (s.app as unknown as { connect(): Promise<void> }).connect();
    await tick();
    return s;
  }
  for (const bad of ['eur', 'ftp://x', '127.0.0.1:7611']) {
    it(`refuses "${bad}" with the banner and sends no request`, async () => {
      const { els, fetchMock } = await connectWith(bad);
      expect(els.get('banner')!.hidden).toBe(false);
      expect(els.get('banner')!.textContent).toBe(`Invalid server URL: ${bad}`);
      expect(els.get('conn')!.textContent).toBe('offline');
      expect(fetchMock).not.toHaveBeenCalled();
    });
  }
  it('refuses an invalid ?server= parameter the same way', async () => {
    const { els, fetchMock } = await connectWith('', '?server=eur');
    expect(els.get('banner')!.textContent).toBe('Invalid server URL: eur');
    expect(fetchMock).not.toHaveBeenCalled();
  });
  it('an empty field connects to the same origin', async () => {
    const { els, fetchMock } = await connectWith('');
    expect(String(fetchMock.mock.calls[0]![0])).toMatch(/^http:\/\/h:1\/v1\/ns\/search/);
    expect(els.get('banner')!.hidden).toBe(true);
    expect(els.get('conn')!.textContent).toBe('connected');
  });
  it('a valid http URL still connects to it', async () => {
    const { els, fetchMock } = await connectWith('http://127.0.0.1:7611');
    expect(String(fetchMock.mock.calls[0]![0])).toMatch(/^http:\/\/127\.0\.0\.1:7611\/v1\/ns\/search/);
    expect(els.get('banner')!.hidden).toBe(true);
  });
});
