// The pricing service's WebSocket protocol (`/ws`; arrakis-pricing-service
// `ws.rs`). Decimals are strings, times ms since the epoch (UTC).

export interface Sweep {
  /** Average price of taking the notional from this side. */
  average: string;
  /** The last level reached. */
  worst: string;
  quantity: string;
}

/** One venue's order book, priced: `quote:<exchange>:<product>:<symbol>`. */
export interface BookQuote {
  type: "book";
  /** The market data depth topic it is computed from. */
  topic: string;
  quote: string;
  synced: boolean;
  at: number;
  book_time: number;
  bid: string | null;
  ask: string | null;
  mid: string | null;
  fee: string;
  bid_after_fee: string | null;
  ask_after_fee: string | null;
  depth: {
    notional: string;
    currency: string;
    notional_in_quote: string | null;
    sell: Sweep | null;
    buy: Sweep | null;
    sell_after_fee: string | null;
    buy_after_fee: string | null;
  };
  liquidity: {
    band: string;
    bid: string | null;
    ask: string | null;
    bid_in_currency: string | null;
    ask_in_currency: string | null;
    currency: string;
  };
}

export type SourceStatus = "included" | "no_book" | "no_rate" | "outlier";

export interface IndexSource {
  /** The market data depth topic. */
  topic: string;
  /** Its mid, in the index's quote; null without a book or a rate. */
  price: string | null;
  weight: string;
  status: SourceStatus;
}

/** `index:<name>`. */
export interface IndexPrice {
  type: "index";
  name: string;
  quote: string;
  at: number;
  median: string | null;
  index: string | null;
  /** The index in other currencies (e.g. TWD). */
  converted: Record<string, string>;
  sources: IndexSource[];
}

/** `mark:<name>`. */
export interface MarkPrice {
  type: "mark";
  name: string;
  quote: string;
  at: number;
  mark: string | null;
  index: string | null;
  contract_mid: string | null;
  last_trade: string | null;
  basis: string | null;
}

export type PriceValue = BookQuote | IndexPrice | MarkPrice;

export interface PriceFrame {
  type: "snapshot" | "update";
  topic: string;
  seq: number;
  /** null until the topic is first computed. */
  value: PriceValue | null;
}

export type Reply =
  | { type: "subscribed"; id?: number; topics: string[] }
  | { type: "unsubscribed"; id?: number; topics: string[] }
  | { type: "topics"; id?: number; topics: string[] }
  | { type: "pong"; id?: number }
  | { type: "error"; id?: number; code: string; message: string };

export type ServerMessage = PriceFrame | Reply;

export type RequestBody =
  | { op: "subscribe"; topics: string[] }
  | { op: "unsubscribe"; topics: string[] }
  | { op: "topics" }
  | { op: "ping" };

export function isFrame(message: ServerMessage): message is PriceFrame {
  return message.type === "snapshot" || message.type === "update";
}

export type TopicKind = "quote" | "index" | "mark";

/** `index:BTCUSDT` → `["index", "BTCUSDT"]`. */
export function topicKind(topic: string): [TopicKind, string] | null {
  const colon = topic.indexOf(":");
  if (colon < 0) return null;
  const kind = topic.slice(0, colon);
  if (kind !== "quote" && kind !== "index" && kind !== "mark") return null;
  return [kind, topic.slice(colon + 1)];
}

/** A market data depth topic's pricing topic: `binance:spot:depth:BTCUSDT` → `quote:binance:spot:BTCUSDT`. */
export function quoteTopic(depthTopic: string): string {
  return `quote:${depthTopic.replace(":depth:", ":")}`;
}

/** A decimal string as a number, for display and charts only; null stays undefined. */
export function num(value: string | null | undefined): number | undefined {
  if (value === null || value === undefined) return undefined;
  const n = Number(value);
  return Number.isFinite(n) ? n : undefined;
}
