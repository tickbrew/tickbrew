// Canonical names (docs/namespace-v2.md § Syntax): `<scheme>:/<segment>/...`, segments percent-encoded as delivered.
// The client never decodes and re-encodes a segment for the wire; it decodes only to display.

/** HTTP path of a canonical name, without `/v1/ns/`: the scheme colon is dropped, nothing else changes. */
export function httpPath(canonical: string): string {
  return canonical.replace(/^([a-z][a-z0-9+.-]*):/, '$1');
}

/** A segment for display ("Fusion%20Markets" -> "Fusion Markets"); text that is not valid percent-encoding is shown as is. */
export function decodeSegment(segment: string): string {
  try { return decodeURIComponent(segment); } catch { return segment; }
}

export interface AccountParts { adapter: string; broker: string; environment: string; number: string }

/** The decoded name parts of `adapter:/<adapter>/<broker>/<environment>/<account>`; null for any other name. */
export function accountParts(path: string): AccountParts | null {
  const m = /^adapter:\/([^/]+)\/([^/]+)\/([^/]+)\/([^/]+)$/.exec(path);
  if (!m) return null;
  return { adapter: decodeSegment(m[1]!), broker: decodeSegment(m[2]!), environment: decodeSegment(m[3]!), number: decodeSegment(m[4]!) };
}

export function accountLabel(path: string): string {
  const p = accountParts(path);
  return p ? `${p.adapter} · ${p.broker} · ${p.environment} · ${p.number}` : decodeSegment(path);
}

/** `<kind>/<symbol>` of an instrument, relative to its account, the symbol still one percent-encoded segment. */
export function instrumentRef(instrumentPath: string, accountPath: string): string | null {
  const prefix = `${accountPath}/instruments/`;
  if (!instrumentPath.startsWith(prefix)) return null;
  const rest = instrumentPath.slice(prefix.length);
  return /^[^/]+\/[^/]+$/.test(rest) ? rest : null;
}

export function quotesPath(instrumentPath: string): string {
  return `${instrumentPath}/quotes`;
}

const NO_SIZE = '—';

/** A quote size for display. A source that gives none (absent, empty or zero) shows a dash, never "0". */
export function formatSize(size: string | null | undefined): string {
  if (size == null || size === '' || /^0+(\.0*)?$/.test(size)) return NO_SIZE;
  return size;
}
