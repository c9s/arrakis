// The services' `/stats` (health counters), read through `/api/stats/<service>`.

/** `wss://host/ws` → `https://host/stats`; unset → the service on this machine. */
export function statsUrl(wsUrl: string | undefined, port: number): string {
  if (!wsUrl) return `http://127.0.0.1:${port}/stats`;
  const url = new URL(wsUrl);
  url.protocol = url.protocol === "wss:" ? "https:" : "http:";
  url.pathname = url.pathname.replace(/\/ws\/?$/, "") + "/stats";
  url.search = "";
  return url.toString();
}

export interface PricingStats {
  started_at: number;
  now: number;
  feed_connects: number;
  feed_disconnects: number;
  last_disconnected: number | null;
  topics: { topic: string; updates: number; last_update: number | null }[];
}

export interface MarketDataStats {
  started_at: number;
  now: number;
  sessions: { session: string; connects: number; disconnects: number; last_connected: number | null; last_disconnected: number | null }[];
  topics: { topic: string; updates: number; last_update: number | null; gaps: number; drops: number; last_stale: number | null }[];
}

/** Per-second rates of a counter between two readings, by key. */
export function rates<T>(
  prev: { now: number; items: T[] } | undefined,
  next: { now: number; items: T[] },
  key: (item: T) => string,
  count: (item: T) => number,
): Map<string, number> {
  const out = new Map<string, number>();
  if (!prev || next.now <= prev.now) return out;
  const before = new Map(prev.items.map((i) => [key(i), count(i)]));
  const seconds = (next.now - prev.now) / 1000;
  for (const item of next.items) {
    const b = before.get(key(item));
    if (b !== undefined && count(item) >= b) out.set(key(item), (count(item) - b) / seconds);
  }
  return out;
}
