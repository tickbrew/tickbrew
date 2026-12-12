// Prices are decimal strings. All arithmetic is integer arithmetic on hundredths (price * 100).
// The instrument SYN has a tick of 0.25 = 25 hundredths. No floating-point math touches an order price.

export const TICK_HUNDREDTHS = 25;

/** Parse a plain decimal string ("99.75", "100", "-1.5") into integer hundredths. Throws on anything else
 *  or when the value has more than two decimals (it would not be representable). */
export function parseHundredths(text: string): number {
  const m = /^(-?)(\d+)(?:\.(\d+))?$/.exec(text.trim());
  if (!m) throw new Error(`not a decimal: ${JSON.stringify(text)}`);
  const frac = m[3] ?? '';
  if (frac.length > 2 && /[1-9]/.test(frac.slice(2))) throw new Error(`more than 2 decimals: ${text}`);
  const h = Number(m[2]) * 100 + Number((frac + '00').slice(0, 2));
  return m[1] === '-' ? -h : h;
}

/** Format integer hundredths as a decimal string with exactly two decimals ("99.75"). */
export function formatHundredths(h: number): string {
  if (!Number.isInteger(h)) throw new Error('hundredths must be an integer');
  const sign = h < 0 ? '-' : '';
  const a = Math.abs(h);
  return `${sign}${Math.floor(a / 100)}.${String(a % 100).padStart(2, '0')}`;
}

/** An instrument's `tick_size` as whole hundredths, or null when the 2-decimal order gesture cannot represent it. */
export function tickToHundredths(tick: string | null | undefined): number | null {
  if (tick == null) return null;
  try {
    const h = parseHundredths(tick);
    return h > 0 ? h : null;
  } catch { return null; }
}

/** Snap integer hundredths to the nearest tick (ties round up), using integer arithmetic only. */
export function snapHundredths(h: number, tick: number = TICK_HUNDREDTHS): number {
  const q = Math.floor((h + Math.floor(tick / 2)) / tick);
  return q * tick;
}

/** Snap a decimal string to the tick and return a decimal string. */
export function snapPrice(price: string, tick: number = TICK_HUNDREDTHS): string {
  return formatHundredths(snapHundredths(parseHundredths(price), tick));
}

/** Convert a chart cursor coordinate (a float produced by pixel geometry, not an order price) to a decimal string
 *  with two decimals, without floating-point multiplication: the rounding is done by the decimal formatter. */
export function cursorToDecimal(cursorPrice: number): string {
  if (!Number.isFinite(cursorPrice)) throw new Error('cursor price is not finite');
  return cursorPrice.toFixed(2);
}

/** Cursor coordinate -> snapped order price string. */
export function snapCursorPrice(cursorPrice: number, tick: number = TICK_HUNDREDTHS): string {
  return snapPrice(cursorToDecimal(cursorPrice), tick);
}

/** Chart-only conversion of a decimal string to a number for drawing. Never used for order prices on the wire. */
export function toChartNumber(price: string): number {
  return Number(price);
}
