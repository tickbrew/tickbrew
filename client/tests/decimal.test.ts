import { describe, expect, it } from 'vitest';
import { tickToHundredths, cursorToDecimal, formatHundredths, parseHundredths, snapCursorPrice, snapHundredths, snapPrice } from '../src/decimal.ts';

describe('decimal parsing and formatting', () => {
  it('parses decimal strings to integer hundredths', () => {
    expect(parseHundredths('99.75')).toBe(9975);
    expect(parseHundredths('100')).toBe(10000);
    expect(parseHundredths('0.05')).toBe(5);
    expect(parseHundredths('99.7')).toBe(9970);
    expect(parseHundredths('-1.50')).toBe(-150);
  });
  it('is exact where binary floats are not', () => {
    // 0.1 + 0.2 !== 0.3 in floats; as hundredths it is exact
    expect(parseHundredths('0.10') + parseHundredths('0.20')).toBe(parseHundredths('0.30'));
    expect(parseHundredths('1.15')).toBe(115); // 1.15 * 100 === 114.99999999999999 in floats
  });
  it('rejects non-decimals and unrepresentable precision', () => {
    expect(() => parseHundredths('abc')).toThrow();
    expect(() => parseHundredths('1e3')).toThrow();
    expect(() => parseHundredths('1.005')).toThrow();
    expect(parseHundredths('1.500')).toBe(150);
  });
  it('formats with two decimals', () => {
    expect(formatHundredths(9975)).toBe('99.75');
    expect(formatHundredths(10000)).toBe('100.00');
    expect(formatHundredths(5)).toBe('0.05');
    expect(formatHundredths(-150)).toBe('-1.50');
    expect(() => formatHundredths(1.5)).toThrow();
  });
});

describe('tick snapping (0.25 = 25 hundredths)', () => {
  it('keeps exact ticks', () => {
    for (const p of ['99.75', '100.00', '100.25', '100.50']) expect(snapPrice(p)).toBe(p);
  });
  it('snaps to the nearest tick', () => {
    expect(snapPrice('99.80')).toBe('99.75');
    expect(snapPrice('99.87')).toBe('99.75');
    expect(snapPrice('99.88')).toBe('100.00');
    expect(snapPrice('100.12')).toBe('100.00');
    expect(snapPrice('100.13')).toBe('100.25');
    expect(snapPrice('100.62')).toBe('100.50');
    expect(snapPrice('100.63')).toBe('100.75');
  });
  it('works on integer hundredths directly', () => {
    expect(snapHundredths(9988)).toBe(10000);
    expect(snapHundredths(12)).toBe(0);
    expect(snapHundredths(13)).toBe(25);
  });
  it('snaps a float cursor coordinate without float drift', () => {
    expect(cursorToDecimal(100.1 + 0.2)).toBe('100.30');
    expect(snapCursorPrice(100.1 + 0.2)).toBe('100.25');
    expect(snapCursorPrice(100.80)).toBe('100.75');
    expect(snapCursorPrice(99.999999)).toBe('100.00');
    expect(() => snapCursorPrice(NaN)).toThrow();
  });
});

describe('tick size from an instrument entry', () => {
  it('converts a tick that is a whole number of hundredths', () => {
    expect(tickToHundredths('0.25')).toBe(25);
    expect(tickToHundredths('0.01')).toBe(1);
    expect(tickToHundredths('1')).toBe(100);
    expect(tickToHundredths('0.250')).toBe(25);
  });
  it('is null for a tick the 2-decimal order gesture cannot represent, or no tick', () => {
    expect(tickToHundredths('0.00001')).toBeNull();
    expect(tickToHundredths('0.005')).toBeNull();
    expect(tickToHundredths('0')).toBeNull();
    expect(tickToHundredths(undefined)).toBeNull();
    expect(tickToHundredths('abc')).toBeNull();
  });
});
