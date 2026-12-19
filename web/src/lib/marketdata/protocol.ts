// The market data service's WebSocket protocol (JSON text frames at /ws).
// Source of truth: crates/arrakis-marketdata-service/src/ws.rs.
//
// Prices and quantities are decimal strings, times milliseconds since the
// epoch, book levels [price, quantity] pairs (quantity "0" in a delta
// removes the level).

export type Level = [price: string, quantity: string];

export interface KLine {
  start_time: number;
  end_time: number;
  open: string;
  high: string;
  low: string;
  close: string;
  volume: string;
  quote_volume: string;
  trade_count: number;
  closed: boolean;
}

/** A public trade; `side` is the taker's (`buy` lifted an ask). */
export interface Trade {
  id: string;
  price: string;
  quantity: string;
  side: "buy" | "sell";
  time: number;
}

/** Rolling 24h statistics as the exchange computes them; the window ends at `event_time`. */
export interface Ticker {
  open: string;
  high: string;
  low: string;
  last: string;
  volume: string;
  quote_volume: string;
  /** 0 where the exchange does not say. */
  trade_count: number;
  window_start: number;
  event_time: number;
}

export interface Levels {
  bids: Level[];
  asks: Level[];
  update_id: number;
  event_time: number;
}

/** A pushed update. Per topic, `seq` goes up by one; a jump comes with a snapshot. */
export type Update =
  | { type: "kline_snapshot"; topic: string; seq: number; klines: KLine[] }
  | { type: "kline"; topic: string; seq: number; kline: KLine }
  | ({ type: "book_snapshot"; topic: string; seq: number } & Levels)
  | ({ type: "book_delta"; topic: string; seq: number } & Levels)
  | { type: "book_stale"; topic: string; seq: number }
  | { type: "trade_snapshot"; topic: string; seq: number; trades: Trade[] }
  | { type: "trade"; topic: string; seq: number; trade: Trade }
  | { type: "ticker_snapshot"; topic: string; seq: number; ticker: Ticker | null }
  | { type: "ticker"; topic: string; seq: number; ticker: Ticker };

export type ErrorCode = "invalid_request" | "not_found" | "too_many_topics" | "unavailable";

/** The answer to a request; `id` echoes the request's. */
export type Reply =
  | { type: "subscribed"; id?: number; topics: string[] }
  | { type: "unsubscribed"; id?: number; topics: string[] }
  | { type: "topics"; id?: number; topics: string[] }
  | { type: "klines"; id?: number; topic: string; seq: number; klines: KLine[] }
  | ({ type: "book"; id?: number; topic: string; seq: number; synced: boolean } & Partial<Levels>)
  | { type: "pong"; id?: number }
  | { type: "error"; id?: number; code: ErrorCode; message: string };

export type ServerMessage = Update | Reply;

export type Request =
  | { op: "subscribe"; id: number; topics: string[]; kline_history?: number }
  | { op: "unsubscribe"; id: number; topics: string[] }
  | { op: "topics"; id: number }
  | { op: "klines"; id: number; topic: string; limit?: number }
  | { op: "book"; id: number; topic: string; depth?: number }
  | { op: "ping"; id: number };

/** A request without its id: the client numbers them. */
export type RequestBody = Request extends infer R ? (R extends { id: number } ? Omit<R, "id"> : never) : never;

const UPDATE_TYPES = new Set([
  "kline_snapshot",
  "kline",
  "book_snapshot",
  "book_delta",
  "book_stale",
  "trade_snapshot",
  "trade",
  "ticker_snapshot",
  "ticker",
]);

export function isUpdate(message: ServerMessage): message is Update {
  return UPDATE_TYPES.has(message.type);
}

export type Product = "spot" | "usdt_futures";
export type Channel = "kline" | "depth" | "trade" | "ticker" | "book_ticker";

/** `{exchange}[-testnet]:{product}:{channel}:{symbol}[:{interval}]` */
export interface TopicInfo {
  key: string;
  exchange: string;
  testnet: boolean;
  product: string;
  channel: string;
  symbol: string;
  interval?: string;
  /** `binance:spot`, `binance-testnet:usdt_futures`: what the topic is published from. */
  venue: string;
}

export function parseTopic(key: string): TopicInfo | null {
  const parts = key.split(":");
  if (parts.length < 4) return null;
  const [venuePart, product, channel, symbol, interval] = parts as [string, string, string, string, string?];
  if (!venuePart || !product || !channel || !symbol) return null;
  if (channel === "kline" ? parts.length !== 5 : parts.length !== 4) return null;
  const testnet = venuePart.endsWith("-testnet");
  return {
    key,
    exchange: testnet ? venuePart.slice(0, -"-testnet".length) : venuePart,
    testnet,
    product,
    channel,
    symbol,
    interval,
    venue: `${venuePart}:${product}`,
  };
}

const INTERVAL_UNITS: Record<string, number> = { s: 1, m: 60, h: 3600, d: 86400, w: 604800, M: 2592000 };

/** `1m` → 60. Unknown forms sort last. */
export function intervalSeconds(interval: string): number {
  const m = /^(\d+)([smhdwM])$/.exec(interval);
  if (!m) return Number.MAX_SAFE_INTEGER;
  return Number(m[1]) * (INTERVAL_UNITS[m[2]!] ?? 0);
}
