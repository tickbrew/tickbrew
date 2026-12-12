// Pure mapping from the order state (authoritative or client-local) to what the chart and the panel show.

import type { Fill, Order, OrderView, Quote } from './model.ts';
import { formatSize } from './names.ts';

export type Tone = 'faint' | 'pending' | 'working' | 'filled' | 'terminal-red' | 'unknown';
export type LineKind = 'dashed-faint' | 'dashed' | 'solid' | 'none' | 'red' | 'amber';

export interface Display {
  /** Machine key of the state: the authoritative state string, or the client-local pseudo-state. */
  key: string;
  /** Label shown in the panel (e.g. "Sending", "Accepted"). */
  label: string;
  tone: Tone;
  line: LineKind;
  /** The chart shows a price line for this order. */
  showLine: boolean;
  /** The chart shows fill markers (one per entry of `fills`). */
  showMarker: boolean;
  /** Every fill of the order, in order; one marker each. */
  fills: Fill[];
  /** Reason text for terminal-red and unknown states. */
  reason: string | null;
  /** "late" mark. */
  late: boolean;
  /** Timestamp (ns epoch for authoritative, ms*1e6 for local) of the entry that produced this state. */
  tsNs: number | null;
}

export const UNKNOWN_TEXT = 'Outcome unknown — not resent';

const LABELS: Record<string, string> = {
  forwarded: 'Forwarded', received: 'Received', submitted: 'Submitted', accepted: 'Accepted', filled: 'Filled',
  triggered: 'Triggered', pending_update: 'Pending update', pending_cancel: 'Pending cancel',
  canceled: 'Canceled', expired: 'Expired', denied: 'Denied', rejected: 'Rejected', refused: 'Refused',
};

function lastTs(view: OrderView): number | null {
  const h = view.order?.history ?? [];
  const last = h[h.length - 1];
  if (!last) return null;
  return last.ts_event ?? last.ts_gateway ?? null;
}

function humanize(state: string): string {
  const t = state.replace(/_/g, ' ').trim();
  return t ? t.charAt(0).toUpperCase() + t.slice(1) : 'Unknown state';
}

/** What the chart and the panel show. An authoritative order without a line price (a market order) never gets a chart line. */
export function displayFor(view: OrderView): Display {
  const d = stateDisplay(view);
  if (view.order && linePrice(view.order) === '') return { ...d, showLine: false, line: 'none' };
  return d;
}

function stateDisplay(view: OrderView): Display {
  const o = view.order;
  if (!o) {
    const base = { fills: [], showMarker: false, late: false, tsNs: view.localTs * 1e6 };
    if (view.local === 'refused') {
      return { ...base, key: 'refused', label: 'Refused', tone: 'terminal-red', line: 'red', showLine: true, reason: view.localReason ?? null };
    }
    if (view.local === 'unknown') {
      return { ...base, key: 'unknown', label: 'Unknown', tone: 'unknown', line: 'amber', showLine: true,
        reason: `${UNKNOWN_TEXT} (${view.localReason ?? 'no response'})` };
    }
    return { ...base, key: 'sending', label: 'Sending', tone: 'faint', line: 'dashed-faint', showLine: true, reason: null };
  }
  const late = o.late === true || view.localLate === true;
  const tsNs = lastTs(view);
  const fills = Array.isArray(o.fills) ? o.fills : [];
  const common = { key: o.state, fills, showMarker: fills.length > 0, late, tsNs };
  switch (o.state) {
    case 'forwarded':
    case 'received':
    case 'submitted':
      return { ...common, label: LABELS[o.state]!, tone: 'pending', line: 'dashed', showLine: true, reason: null };
    case 'accepted':
    case 'triggered':
    case 'pending_update':
    case 'pending_cancel':
      return { ...common, label: LABELS[o.state]!, tone: 'working', line: 'solid', showLine: true, reason: null };
    case 'partially_filled':
      return { ...common, label: `Partially filled ${o.filled_quantity ?? '0'}/${o.quantity}`, tone: 'working', line: 'solid', showLine: true, reason: null };
    case 'filled':
      return { ...common, label: 'Filled', tone: 'filled', line: 'none', showLine: false, reason: null,
        tsNs: fills.length > 0 ? fills[fills.length - 1]!.ts_event : tsNs };
    case 'denied':
    case 'rejected':
    case 'refused':
      return { ...common, label: LABELS[o.state]!, tone: 'terminal-red', line: 'red', showLine: true, reason: o.reason ?? null };
    case 'unknown': {
      const why = o.unknown_reason ? ` (${o.unknown_reason})` : '';
      return { ...common, label: 'Unknown', tone: 'unknown', line: 'amber', showLine: true, reason: `${UNKNOWN_TEXT}${why}` };
    }
    case 'canceled':
    case 'expired':
      return { ...common, label: LABELS[o.state]!, tone: 'faint', line: 'none', showLine: false, reason: o.reason ?? null };
    default:
      // A state this client does not know (a newer Gateway): neutral label, the line stays visible, never throws.
      return { ...common, label: humanize(String(o.state)), tone: 'faint', line: 'dashed-faint', showLine: true, reason: o.reason ?? null };
  }
}

const side = (v: OrderView): string => (v.side === 'buy' ? 'Buy' : 'Sell');

/** Price text of an order by type, decimal strings untouched; empty for a market order. */
function priceText(o: Order, sep: string): string {
  switch (o.order_type) {
    case 'market': return '';
    case 'stop': return `${sep}trigger ${o.trigger_price ?? '?'}`;
    case 'stop_limit': return `${sep}trigger ${o.trigger_price ?? '?'} limit ${o.price ?? '?'}`;
    default: return `${sep}@ ${o.price ?? '?'}`;
  }
}

const typeWord = (t: string): string => t.replace(/_/g, '-');

/** Chart line label: side, quantity, price(s) by order type, then the state label. */
export function orderLineLabel(v: OrderView, label: string, late: boolean): string {
  const o = v.order;
  const tail = `· ${label}${late ? ' (late)' : ''}`;
  if (!o) return `${side(v)} ${v.quantity} @ ${v.price} ${tail}`;
  const kind = o.order_type === 'limit' ? '' : ` ${typeWord(o.order_type)}`;
  const pt = priceText(o, ' ');
  return `${side(v)} ${o.quantity}${kind}${pt} ${tail}`;
}

/** Panel cell text: "Buy limit 2 @ 99.75", "Buy stop 2 trigger 100.75". */
export function orderSummary(v: OrderView): string {
  const o = v.order;
  if (!o) return `${side(v)} limit ${v.quantity} @ ${v.price}`;
  return `${side(v)} ${typeWord(o.order_type)} ${o.quantity}${priceText(o, ' ')}`;
}

/** Format a ns-epoch timestamp as HH:MM:SS.mmm (UTC) for the panel. */
export function formatTs(tsNs: number | null): string {
  if (tsNs == null) return '--';
  const d = new Date(Math.round(tsNs / 1e6));
  return d.toISOString().slice(11, 23);
}

/** The price the chart draws the order line at: the trigger for a stop, the limit price otherwise
 *  (a stop-limit sits at its limit price; the trigger is in the label). Market orders have none. */
export function linePrice(o: Order): string {
  if (o.order_type === 'stop') return o.trigger_price ?? o.price ?? '';
  return o.price ?? o.trigger_price ?? '';
}

/** Texts of the quote readout; a size the source does not give is shown as a dash. */
export function quoteReadout(q: Quote): { bid: string; ask: string; bidSize: string; askSize: string } {
  return { bid: q.bid, ask: q.ask, bidSize: formatSize(q.bid_size), askSize: formatSize(q.ask_size) };
}
