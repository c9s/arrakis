// Pure helpers for the pricing pages: who a source is, its color, how
// healthy an index looks. No React, unit-tested.

import { setting } from "@/lib/marketdata/settings";
import { bps } from "@/lib/pricing/history";
import { num, type IndexPrice, type SourceStatus } from "@/lib/pricing/protocol";
import { splitSymbol } from "@/lib/symbols";

/**
 * Exchanges in a fixed color order (validated categorical slots on the dark
 * panel surface): a venue keeps its color on every page and chart, whatever
 * else is shown. Later exchanges fall back to gray, labeled.
 */
const EXCHANGES = ["binance", "kraken", "max", "backpack", "bybit", "bitfinex", "okx"] as const;
// Bitfinex takes violet: of the free slots it stands furthest from the four
// deployed venues (only Binance's blue is close, for protanopes; venue names
// always sit beside the swatch).
const COLORS = ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#9887ef", "#0aac23"] as const;
const OTHER = "#8d98a8";

const EXCHANGE_NAMES: Record<string, string> = {
  binance: "Binance",
  kraken: "Kraken",
  max: "MAX",
  backpack: "Backpack",
  bybit: "Bybit",
  okx: "OKX",
  kucoin: "KuCoin",
  bitget: "Bitget",
  bitfinex: "Bitfinex",
  coinbase: "Coinbase",
};

const PRODUCTS: Record<string, string> = { spot: "", usdt_futures: "USDT-M" };

export interface SourceInfo {
  /** The market data depth topic. */
  topic: string;
  exchange: string;
  product: string;
  symbol: string;
  quote: string | undefined;
  /** `Binance USDC`, `Kraken USD`, `Binance USDT-M USDT`. */
  label: string;
  /** Same exchange, product and quote: one column across indexes. */
  column: string;
  color: string;
  /** Quoted in another currency than the index (converted): drawn dashed. */
  converted: boolean;
}

export function exchangeName(exchange: string): string {
  return EXCHANGE_NAMES[exchange] ?? exchange.toUpperCase();
}

export function exchangeColor(exchange: string): string {
  const i = (EXCHANGES as readonly string[]).indexOf(exchange);
  return i < 0 ? OTHER : COLORS[i]!;
}

export function exchangeRank(exchange: string): number {
  const i = (EXCHANGES as readonly string[]).indexOf(exchange);
  return i < 0 ? EXCHANGES.length : i;
}

/** `binance:spot:depth:BTCUSDC` in an index quoted in USDT. */
export function sourceInfo(topic: string, indexQuote?: string): SourceInfo {
  const [exchange = topic, product = "", , symbol = ""] = topic.split(":");
  const quote = splitSymbol(symbol)[1];
  const productLabel = PRODUCTS[product] ?? product;
  const label = [exchangeName(exchange), productLabel, quote].filter(Boolean).join(" ");
  return {
    topic,
    exchange,
    product,
    symbol,
    quote,
    label,
    column: `${exchange}:${product}:${quote ?? symbol}`,
    color: exchangeColor(exchange),
    converted: indexQuote !== undefined && quote !== undefined && quote !== indexQuote,
  };
}

/** Columns for a set of sources: by exchange order, then quote. */
export function sourceColumns(infos: Iterable<SourceInfo>): { column: string; label: string; color: string }[] {
  const seen = new Map<string, SourceInfo>();
  for (const info of infos) if (!seen.has(info.column)) seen.set(info.column, info);
  return [...seen.values()]
    .sort(
      (a, b) =>
        exchangeRank(a.exchange) - exchangeRank(b.exchange) ||
        a.exchange.localeCompare(b.exchange) ||
        a.product.localeCompare(b.product) ||
        (a.quote ?? "").localeCompare(b.quote ?? ""),
    )
    .map((i) => ({ column: i.column, label: i.label, color: i.color }));
}

export const STATUS_LABELS: Record<SourceStatus, string> = {
  included: "Included",
  no_book: "No book",
  no_rate: "No rate",
  outlier: "Outlier",
};

export type Tone = "ok" | "warn" | "bad";

export interface IndexHealth {
  tone: Tone;
  /** Why, short: `All 6 sources`, `1 outlier`, `Stale 12 s`, `No price`. */
  label: string;
  included: number;
  total: number;
  /** Excluded sources by reason. */
  excluded: Partial<Record<SourceStatus, number>>;
  /** Highest minus lowest included source, bps of the index. */
  spreadBps: number | undefined;
  /** Since the service computed it. */
  ageMs: number;
}

/** Older than this, a value is stale (the service publishes every 100 ms while books move). */
export const STALE_MS = 10_000;
const SLOW_MS = 3_000;

export function indexHealth(value: IndexPrice, now: number): IndexHealth {
  const index = num(value.index);
  const included = value.sources.filter((s) => s.status === "included");
  const excluded: Partial<Record<SourceStatus, number>> = {};
  for (const s of value.sources) if (s.status !== "included") excluded[s.status] = (excluded[s.status] ?? 0) + 1;
  const prices = included.map((s) => num(s.price)).filter((p): p is number => p !== undefined);
  const spreadBps =
    prices.length >= 2 && index ? ((Math.max(...prices) - Math.min(...prices)) / index) * 10_000 : undefined;
  const ageMs = Math.max(0, now - value.at);
  const out = (tone: Tone, label: string): IndexHealth => ({
    tone,
    label,
    included: included.length,
    total: value.sources.length,
    excluded,
    spreadBps,
    ageMs,
  });
  if (index === undefined) return out("bad", "No price");
  if (ageMs > STALE_MS) return out("bad", `Stale ${Math.round(ageMs / 1000)} s`);
  const reasons = Object.entries(excluded).map(
    ([status, n]) => `${n} ${STATUS_LABELS[status as SourceStatus].toLowerCase()}`,
  );
  if (reasons.length) return out("warn", reasons.join(", "));
  if (ageMs > SLOW_MS) return out("warn", `Slow ${Math.round(ageMs / 1000)} s`);
  return out("ok", `All ${value.sources.length} sources`);
}

/** Each source's distance from the index, bps, by column. */
export function deviations(value: IndexPrice): Map<string, { bps: number | undefined; status: SourceStatus; info: SourceInfo }> {
  const index = num(value.index);
  const out = new Map<string, { bps: number | undefined; status: SourceStatus; info: SourceInfo }>();
  for (const s of value.sources) {
    const info = sourceInfo(s.topic, value.quote);
    out.set(info.column, { bps: bps(num(s.price), index), status: s.status, info });
  }
  return out;
}

/** `BTCUSDT` → `BTC`. */
export function assetOf(indexName: string): string {
  return splitSymbol(indexName)[0];
}

/**
 * A diverging fill for a bps deviation: blue below the index, orange above,
 * strength by magnitude up to `cap`; near zero stays neutral.
 */
export function deviationFill(value: number | undefined, cap = 20): string {
  if (value === undefined) return "transparent";
  const strength = Math.min(1, Math.abs(value) / cap);
  if (strength < 0.05) return "transparent";
  const rgb = value < 0 ? "51,140,237" : "231,102,36";
  return `rgba(${rgb},${(0.12 + 0.5 * strength).toFixed(3)})`;
}

/** Prices in each index's own quote, or converted to one currency (TWD). */
export type DisplayCurrency = "quote" | "TWD";
const currency = setting<DisplayCurrency>("arrakis.pricingCurrency", ["quote", "TWD"], "quote");
export const useDisplayCurrency = currency.use;
export const setDisplayCurrency = currency.set;

/** The index in the chosen currency: `[price, currency]`; falls back to the quote. */
export function displayPrice(value: IndexPrice, choice: DisplayCurrency): [number | undefined, string] {
  if (choice !== "quote") {
    const converted = num(value.converted[choice]);
    if (converted !== undefined) return [converted, choice];
  }
  return [num(value.index), value.quote];
}
