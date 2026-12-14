// Vela Charts (LuxAlgo, open-source core, Apache-2.0) adapter for ChartPort. The only module that imports Vela.

import { Vela } from '@luxalgo/vela';
import type { Candle } from '../candles.ts';
import { themeMode, type ChartPort, type FillMarker, type OrderLine, type ThemeMode } from './port.ts';
import { toChartNumber } from '../decimal.ts';

const PROVIDER = 'tb';
export const SYMBOL = 'tb:SYN';
export const TIMEFRAME = '5S';

const COLORS = { dashed: '#76A0EF', faint: 'rgba(118,160,239,0.45)', solid: '#76A0EF', red: '#E5484D', amber: '#F5A524', buy: '#3FB68B', sell: '#E5484D' };

type OnBar = (bar: { time: number; open: number; high: number; low: number; close: number }) => void;

export class VelaChartPort implements ChartPort {
  private chart: Vela | null = null;
  private container: HTMLElement | null = null;
  private candles: Candle[] = [];
  private subscribers = new Set<OnBar>();
  private ctxCb: ((p: number, x: number, y: number) => void) | null = null;
  private cursorPrice: number | null = null;
  private themeCb: ((m: ThemeMode) => void) | null = null;
  private lineIds = new Map<string, string>(); // our id -> drawing id
  private markerIds = new Map<string, string[]>();
  private lastLines: readonly OrderLine[] = [];
  private lastMarkers: readonly FillMarker[] = [];

  mount(container: HTMLElement): void {
    this.container = container;
    container.addEventListener('contextmenu', this.onContextMenu, true);
  }

  private ensureChart(): void {
    if (this.chart || !this.container || this.candles.length === 0) return;
    const feed = this;
    this.chart = new Vela(this.container, { symbol: SYMBOL, timeframe: TIMEFRAME, live: true, theme: 'dark' });
    this.chart.data.registerProvider(PROVIDER, {
      async getBars() { return feed.candles.map((c) => ({ ...c })); },
      subscribe(_t: string, _tf: string, onBar: OnBar) { feed.subscribers.add(onBar); return () => { feed.subscribers.delete(onBar); }; },
    } as never);
    this.chart.on('theme:changed', (t: { background: string }) => this.themeCb?.(themeMode(t.background)));
    this.chart.renderer.onCrosshairMove((e: { price?: number | null; paneKind?: string | null }) => {
      this.cursorPrice = e.paneKind === 'price' && typeof e.price === 'number' ? e.price : null;
    });
    void this.chart.ready().then(() => { this.applyLines(); this.applyMarkers(); });
  }

  setCandles(candles: readonly Candle[]): void {
    this.candles = candles.map((c) => ({ ...c }));
    if (this.chart) { void this.chart.setMarket({ symbol: SYMBOL, timeframe: TIMEFRAME }); return; } // reload from the provider
    this.ensureChart();
  }

  updateQuote(candle: Candle): void {
    const i = this.candles.findIndex((c) => c.time === candle.time);
    if (i >= 0) this.candles[i] = { ...candle }; else this.candles.push({ ...candle });
    if (!this.chart) { this.ensureChart(); return; }
    for (const s of this.subscribers) s({ ...candle });
  }

  onContextMenuPrice(cb: (cursorPrice: number, clientX: number, clientY: number) => void): void {
    this.ctxCb = cb;
  }

  onThemeChanged(cb: (mode: ThemeMode) => void): void {
    this.themeCb = cb;
  }

  private onContextMenu = (ev: MouseEvent): void => {
    ev.preventDefault();
    ev.stopPropagation(); // keep the chart library's own right-click menu out of the way
    if (this.cursorPrice == null) return;
    this.ctxCb?.(this.cursorPrice, ev.clientX, ev.clientY);
  };

  private styleFor(kind: OrderLine['kind']): { lineColor: string; lineStyle: 'solid' | 'dashed' | 'dotted'; lineWidth: number } {
    switch (kind) {
      case 'dashed-faint': return { lineColor: COLORS.faint, lineStyle: 'dashed', lineWidth: 1 };
      case 'dashed': return { lineColor: COLORS.dashed, lineStyle: 'dashed', lineWidth: 2 };
      case 'solid': return { lineColor: COLORS.solid, lineStyle: 'solid', lineWidth: 2 };
      case 'red': return { lineColor: COLORS.red, lineStyle: 'solid', lineWidth: 2 };
      case 'amber': return { lineColor: COLORS.amber, lineStyle: 'dotted', lineWidth: 2 };
      default: return { lineColor: COLORS.dashed, lineStyle: 'dashed', lineWidth: 1 };
    }
  }

  setOrderLines(lines: readonly OrderLine[]): void {
    this.lastLines = lines;
    this.applyLines();
  }

  private applyLines(): void {
    const ch = this.chart;
    if (!ch) return;
    const wanted = new Set(this.lastLines.map((l) => l.id));
    for (const [id, did] of [...this.lineIds]) if (!wanted.has(id)) { ch.drawings.remove(did); this.lineIds.delete(id); }
    const t = this.candles[this.candles.length - 1]?.time ?? Date.now();
    for (const l of this.lastLines) {
      const old = this.lineIds.get(l.id);
      if (old) ch.drawings.remove(old); // style changes with the state: recreate
      const d = ch.drawings.add('hline', {
        anchors: [{ time: t, price: toChartNumber(l.price) }],
        style: this.styleFor(l.kind),
        text: { value: l.label, size: 'small', hAlign: 'right', vAlign: 'top', color: l.kind === 'red' ? COLORS.red : l.kind === 'amber' ? COLORS.amber : undefined },
        locked: true,
        zIndex: 1000,
      } as never);
      if (d) this.lineIds.set(l.id, d.id);
    }
  }

  setFillMarkers(markers: readonly FillMarker[]): void {
    this.lastMarkers = markers;
    this.applyMarkers();
  }

  private applyMarkers(): void {
    const ch = this.chart;
    if (!ch) return;
    const wanted = new Set(this.lastMarkers.map((m) => m.id));
    for (const [id, dids] of [...this.markerIds]) if (!wanted.has(id)) { dids.forEach((d) => ch.drawings.remove(d)); this.markerIds.delete(id); }
    for (const m of this.lastMarkers) {
      if (this.markerIds.has(m.id)) continue;
      const anchors = [{ time: m.timeMs, price: toChartNumber(m.price) }];
      const a = ch.drawings.add(m.side === 'buy' ? 'arrowmarkup' : 'arrowmarkdown', { anchors, locked: true, zIndex: 1000 } as never);
      const t = ch.drawings.add('text', { anchors, text: { value: m.label, size: 'small', hAlign: 'left', vAlign: 'center' }, locked: true, zIndex: 1000 } as never);
      this.markerIds.set(m.id, [a, t].filter((x) => x != null).map((x) => x!.id));
    }
  }

  destroy(): void {
    this.container?.removeEventListener('contextmenu', this.onContextMenu, true);
    this.chart?.destroy();
    this.chart = null;
  }
}
