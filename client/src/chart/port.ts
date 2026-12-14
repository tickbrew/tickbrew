// The renderer port. Only the adapter in ./vela.ts imports the chart library.

import type { Candle } from '../candles.ts';
import type { LineKind } from '../display.ts';

export interface OrderLine {
  id: string; price: string; kind: LineKind; label: string; side: 'buy' | 'sell';
}
export interface FillMarker {
  /** Unique per fill (`<command_id>#<index>`). */
  id: string;
  /** command_id of the order the fill belongs to. */
  orderId: string;
  price: string; timeMs: number; side: 'buy' | 'sell'; label: string;
}

export type ThemeMode = 'dark' | 'light';

/** Light when the relative luminance of the chart background exceeds 0.5; anything unparsable stays dark. */
export function themeMode(background: string): ThemeMode {
  const c = background.trim();
  let rgb: number[] | null = null;
  const hex = /^#([0-9a-f]{3}|[0-9a-f]{6})$/i.exec(c);
  if (hex) {
    const h = hex[1]!.length === 3 ? hex[1]!.split('').map((x) => x + x).join('') : hex[1]!;
    rgb = [0, 2, 4].map((i) => parseInt(h.slice(i, i + 2), 16));
  } else {
    const m = /^rgba?\(\s*(\d+)[\s,]+(\d+)[\s,]+(\d+)/i.exec(c);
    if (m) rgb = [Number(m[1]), Number(m[2]), Number(m[3])];
  }
  if (!rgb) return 'dark';
  const [r, g, b] = rgb.map((v) => { const x = v / 255; return x <= 0.03928 ? x / 12.92 : ((x + 0.055) / 1.055) ** 2.4; }) as [number, number, number];
  return 0.2126 * r + 0.7152 * g + 0.0722 * b > 0.5 ? 'light' : 'dark';
}

export interface ChartPort {
  mount(container: HTMLElement): void;
  setCandles(candles: readonly Candle[]): void;
  updateQuote(candle: Candle): void;
  setOrderLines(lines: readonly OrderLine[]): void;
  setFillMarkers(markers: readonly FillMarker[]): void;
  /** Called with the raw cursor price (a float from pixel geometry) and screen position of a right-click. */
  onContextMenuPrice(cb: (cursorPrice: number, clientX: number, clientY: number) => void): void;
  /** Called with the new mode whenever the chart theme changes (the chart settings or `setTheme`). */
  onThemeChanged(cb: (mode: ThemeMode) => void): void;
  destroy(): void;
}
