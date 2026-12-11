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

export interface ChartPort {
  mount(container: HTMLElement): void;
  setCandles(candles: readonly Candle[]): void;
  updateQuote(candle: Candle): void;
  setOrderLines(lines: readonly OrderLine[]): void;
  setFillMarkers(markers: readonly FillMarker[]): void;
  /** Called with the raw cursor price (a float from pixel geometry) and screen position of a right-click. */
  onContextMenuPrice(cb: (cursorPrice: number, clientX: number, clientY: number) => void): void;
  destroy(): void;
}
