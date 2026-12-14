// "One gesture, one request": a menu choice produces exactly one submit, guarded against double activation.

import { snapCursorPrice, TICK_HUNDREDTHS } from './decimal.ts';

export type Side = 'buy' | 'sell';

/** `account` is the account's canonical name; `instrument` is `<kind>/<symbol>` relative to it (symbol percent-encoded). */
export interface SubmitIntent { commandId: string; account: string; instrument: string; side: Side; price: string }

/** RFC 4122 v4 UUID. `crypto.randomUUID` exists only in secure contexts; plain-HTTP remote clients (S7) need the fallback. */
export function uuidV4(c: Pick<Crypto, 'getRandomValues'> & { randomUUID?: () => string } = crypto): string {
  if (typeof c.randomUUID === 'function') return c.randomUUID();
  const b = c.getRandomValues(new Uint8Array(16));
  b[6] = (b[6]! & 0x0f) | 0x40;
  b[8] = (b[8]! & 0x3f) | 0x80;
  const h = [...b].map((x) => x.toString(16).padStart(2, '0')).join('');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

export function newCommandId(): string {
  return uuidV4();
}

/** A context-menu session opened by one right-click. It can be chosen at most once; later choices are ignored. */
export class MenuSession {
  readonly price: string;
  readonly account: string;
  readonly instrument: string;
  private used = false;
  private readonly submit: (i: SubmitIntent) => void;
  private readonly idGen: () => string;
  constructor(account: string, instrument: string, cursorPrice: number, submit: (i: SubmitIntent) => void,
    idGen: () => string = newCommandId, tickHundredths: number = TICK_HUNDREDTHS) {
    this.account = account;
    this.instrument = instrument;
    this.submit = submit;
    this.idGen = idGen;
    this.price = snapCursorPrice(cursorPrice, tickHundredths);
  }
  labelFor(side: Side): string {
    return `${side === 'buy' ? 'Buy' : 'Sell'} limit 1 @ ${this.price}`;
  }
  /** The side comes only from the chosen menu item. Returns true when a request was issued. */
  choose(side: Side): boolean {
    if (this.used) return false;
    this.used = true;
    this.submit({ commandId: this.idGen(), account: this.account, instrument: this.instrument, side, price: this.price });
    return true;
  }
}

export function submitBody(i: SubmitIntent): Record<string, string> {
  return { op: 'submit', command_id: i.commandId, instrument: i.instrument, side: i.side, order_type: 'limit', quantity: '1', price: i.price };
}
