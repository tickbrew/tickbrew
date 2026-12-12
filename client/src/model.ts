// Types for the Gateway contract (docs/gateway-api-v1.md, docs/namespace-v2.md) and the client-local order view.

export type OrderState =
  | 'forwarded' | 'received' | 'submitted' | 'accepted' | 'triggered' | 'pending_update' | 'pending_cancel'
  | 'partially_filled' | 'filled' | 'canceled' | 'expired' | 'denied' | 'rejected' | 'refused' | 'unknown';

export type OrderType = 'market' | 'limit' | 'stop' | 'stop_limit';

export interface HistoryEntry { state: string; ts_gateway?: number; ts_event?: number }
export interface Fill {
  price: string; quantity: string; ts_event: number; trade_id?: string | null; position_id?: string | null;
}

/** A cancel or modify command of an order (docs/gateway-api-v1.md `<command>`); shown read-only. */
export interface OrderCommand {
  command_id: string;
  op: 'cancel' | 'modify' | string;
  requested?: { quantity?: string | null; price?: string | null; trigger_price?: string | null } | null;
  state: string;
  reason?: string | null;
  unknown_reason?: string | null;
  late?: boolean;
  history?: HistoryEntry[];
}

export interface Order {
  command_id: string;
  /** Canonical name of the account the order belongs to. */
  path: string;
  symbol: string;
  side: 'buy' | 'sell';
  order_type: OrderType | string;
  quantity: string;
  /** Limit price; null for market and stop orders. */
  price: string | null;
  trigger_price?: string | null;
  state: OrderState | string;
  client_order_id?: string | null;
  venue_order_id?: string | null;
  filled_quantity?: string | null;
  avg_px?: string | null;
  fills?: Fill[];
  commands?: OrderCommand[];
  reason?: string | null;
  unknown_reason?: string | null;
  late?: boolean;
  history: HistoryEntry[];
}

/** A quote of an instrument; sizes are absent when the source gives none. */
export interface Quote {
  path?: string; bid: string; ask: string; bid_size?: string; ask_size?: string; ts_event: number; ts_init?: number;
}

/** One `search:` result (docs/namespace-v2.md § search:). `path` is the canonical name. */
export interface SearchResult {
  path: string; kind: 'account' | 'instrument' | string; title: string; adapter?: string; broker?: string; environment?: string;
}

/** Client-local pseudo-states, not authoritative. */

/** What the client keeps per order: the authoritative order (when known) or a local placeholder. */
export interface OrderView {
  command_id: string;
  account: string;
  /** Decoded symbol of a client-local placeholder's instrument; the authoritative order carries its own. */
  symbol?: string;
  side: 'buy' | 'sell';
  price: string;
  quantity: string;
  /** Present once the Gateway answered or a watch delivered it. */
  order?: Order;
  /** Client-local state before a response, or after a request that failed without a response. */
  local?: 'sending' | 'unknown' | 'refused';
  localReason?: string;
  /** The client showed Unknown before this authoritative state arrived: it is late for the user. */
  localLate?: boolean;
  localTs: number; // ms epoch when the gesture happened
}
