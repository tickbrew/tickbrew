import { describe, expect, it } from 'vitest';
import { accountLabel, accountParts, decodeSegment, formatSize, httpPath, instrumentRef, quotesPath } from '../src/names.ts';

const CT = 'adapter:/cTrader/Fusion%20Markets/demo/10161651';
const SIM = 'adapter:/sim/TickBrew/sim/SIM-001';

describe('HTTP paths from canonical names', () => {
  it('strips the scheme colon only and keeps every segment as delivered (no decode, no re-encode)', () => {
    expect(httpPath(SIM)).toBe('adapter/sim/TickBrew/sim/SIM-001');
    expect(httpPath(`${CT}/instruments/cfd/EURUSD/quotes`)).toBe('adapter/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD/quotes');
    expect(httpPath('adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/BTC%2FUSD')).toBe('adapter/sim/TickBrew/sim/SIM-001/instruments/cfd/BTC%2FUSD');
    expect(httpPath('adapter:/a/50%25')).toBe('adapter/a/50%25');
  });
  it('keeps a query after the scheme', () => {
    expect(httpPath('search:?kind=account')).toBe('search?kind=account');
    expect(httpPath('users:/me')).toBe('users/me');
  });
});

describe('displaying names', () => {
  it('decodes segments for display only', () => {
    expect(decodeSegment('Fusion%20Markets')).toBe('Fusion Markets');
    expect(decodeSegment('BTC%2FUSD')).toBe('BTC/USD');
    expect(decodeSegment('100%')).toBe('100%'); // not valid percent-encoding: shown as delivered
  });
  it('splits an account name into adapter, broker, environment and number', () => {
    expect(accountParts(CT)).toEqual({ adapter: 'cTrader', broker: 'Fusion Markets', environment: 'demo', number: '10161651' });
    expect(accountParts(SIM)).toEqual({ adapter: 'sim', broker: 'TickBrew', environment: 'sim', number: 'SIM-001' });
    expect(accountParts('adapter:/sim/TickBrew')).toBeNull();
    expect(accountParts(`${SIM}/orders`)).toBeNull();
  });
  it('labels an account by its decoded parts', () => {
    expect(accountLabel(CT)).toBe('cTrader · Fusion Markets · demo · 10161651');
  });
});

describe('instrument references', () => {
  it('is <kind>/<symbol> relative to the account, symbol still percent-encoded', () => {
    expect(instrumentRef(`${CT}/instruments/cfd/EURUSD`, CT)).toBe('cfd/EURUSD');
    expect(instrumentRef(`${SIM}/instruments/currency_pair/BTC%2FUSD`, SIM)).toBe('currency_pair/BTC%2FUSD');
  });
  it('is null for an instrument of another account or a path that is not an instrument', () => {
    expect(instrumentRef(`${CT}/instruments/cfd/EURUSD`, SIM)).toBeNull();
    expect(instrumentRef(`${SIM}/orders`, SIM)).toBeNull();
    expect(instrumentRef(`${SIM}/instruments/cfd`, SIM)).toBeNull();
  });
  it('quotes live under the instrument', () => {
    expect(quotesPath(`${CT}/instruments/cfd/EURUSD`)).toBe(`${CT}/instruments/cfd/EURUSD/quotes`);
  });
});

describe('quote sizes', () => {
  it('shows a dash for a source that gives no size, never 0', () => {
    expect(formatSize(undefined)).toBe('—');
    expect(formatSize(null)).toBe('—');
    expect(formatSize('')).toBe('—');
    expect(formatSize('0')).toBe('—');
    expect(formatSize('0.00')).toBe('—');
  });
  it('shows a given size as delivered', () => {
    expect(formatSize('10')).toBe('10');
    expect(formatSize('1.5')).toBe('1.5');
    expect(formatSize('100000')).toBe('100000');
  });
});
