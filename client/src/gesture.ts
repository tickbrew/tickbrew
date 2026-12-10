// "One gesture, one request": a menu choice produces exactly one submit, guarded against double activation.

import { snapCursorPrice } from './decimal.ts';

export type Side = 'buy' | 'sell';

export interface SubmitIntent { commandId: string; account: string; side: Side; price: string }

export function newCommandId(): string {
  return crypto.randomUUID();
}

/** A context-menu session opened by one right-click. It can be chosen at most once; later choices are ignored. */
export class MenuSession {
  readonly price: string;
  readonly account: string;
  private used = false;
  private readonly submit: (i: SubmitIntent) => void;
  private readonly idGen: () => string;
  constructor(account: string, cursorPrice: number, submit: (i: SubmitIntent) => void, idGen: () => string = newCommandId) {
    this.account = account;
    this.submit = submit;
    this.idGen = idGen;
    this.price = snapCursorPrice(cursorPrice);
  }
  labelFor(side: Side): string {
    return `${side === 'buy' ? 'Buy' : 'Sell'} limit 1 @ ${this.price}`;
  }
  /** The side comes only from the chosen menu item. Returns true when a request was issued. */
  choose(side: Side): boolean {
    if (this.used) return false;
    this.used = true;
    this.submit({ commandId: this.idGen(), account: this.account, side, price: this.price });
    return true;
  }
}

export function submitBody(i: SubmitIntent): Record<string, string> {
  return { op: 'submit', command_id: i.commandId, symbol: 'SYN', side: i.side, order_type: 'limit', quantity: '1', price: i.price };
}
