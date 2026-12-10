// Pure mapping from the order state (authoritative or client-local) to what the chart and the panel show.

import type { OrderView } from './model.ts';

export type Tone = 'faint' | 'pending' | 'working' | 'filled' | 'terminal-red' | 'unknown';
export type LineKind = 'dashed-faint' | 'dashed' | 'solid' | 'none' | 'red' | 'amber';

export interface Display {
  /** Label shown in the panel (e.g. "Sending", "Accepted"). */
  label: string;
  tone: Tone;
  line: LineKind;
  /** The chart shows a price line for this order. */
  showLine: boolean;
  /** The chart shows a fill marker. */
  showMarker: boolean;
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
  canceled: 'Canceled', expired: 'Expired', denied: 'Denied', rejected: 'Rejected', refused: 'Refused',
};

function lastTs(view: OrderView): number | null {
  const h = view.order?.history ?? [];
  const last = h[h.length - 1];
  if (!last) return null;
  return last.ts_event ?? last.ts_gateway ?? null;
}

export function displayFor(view: OrderView): Display {
  const o = view.order;
  if (!o) {
    if (view.local === 'refused') {
      return { label: 'Refused', tone: 'terminal-red', line: 'red', showLine: true, showMarker: false,
        reason: view.localReason ?? null, late: false, tsNs: view.localTs * 1e6 };
    }
    if (view.local === 'unknown') {
      return { label: 'Unknown', tone: 'unknown', line: 'amber', showLine: true, showMarker: false,
        reason: `${UNKNOWN_TEXT} (${view.localReason ?? 'no response'})`, late: false, tsNs: view.localTs * 1e6 };
    }
    return { label: 'Sending', tone: 'faint', line: 'dashed-faint', showLine: true, showMarker: false,
      reason: null, late: false, tsNs: view.localTs * 1e6 };
  }
  const late = o.late === true || view.localLate === true;
  const tsNs = lastTs(view);
  switch (o.state) {
    case 'forwarded':
    case 'received':
    case 'submitted':
      return { label: LABELS[o.state]!, tone: 'pending', line: 'dashed', showLine: true, showMarker: false, reason: null, late, tsNs };
    case 'accepted':
      return { label: 'Accepted', tone: 'working', line: 'solid', showLine: true, showMarker: false, reason: null, late, tsNs };
    case 'filled':
      return { label: 'Filled', tone: 'filled', line: 'none', showLine: false, showMarker: o.fill != null, reason: null, late, tsNs: o.fill?.ts_event ?? tsNs };
    case 'denied':
    case 'rejected':
    case 'refused':
      return { label: LABELS[o.state]!, tone: 'terminal-red', line: 'red', showLine: true, showMarker: false,
        reason: o.reason ?? null, late, tsNs };
    case 'unknown': {
      const why = o.unknown_reason ? ` (${o.unknown_reason})` : '';
      return { label: 'Unknown', tone: 'unknown', line: 'amber', showLine: true, showMarker: false,
        reason: `${UNKNOWN_TEXT}${why}`, late, tsNs };
    }
    default:
      // canceled / expired: terminal, no working line
      return { label: LABELS[o.state] ?? o.state, tone: 'faint', line: 'none', showLine: false, showMarker: false, reason: o.reason ?? null, late, tsNs };
  }
}

/** Format a ns-epoch timestamp as HH:MM:SS.mmm (UTC) for the panel. */
export function formatTs(tsNs: number | null): string {
  if (tsNs == null) return '--';
  const d = new Date(Math.round(tsNs / 1e6));
  return d.toISOString().slice(11, 23);
}
