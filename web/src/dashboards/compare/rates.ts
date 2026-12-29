import type { PriceUnit } from "@/dashboards/markets/markets";
import { fmt } from "@/lib/format";
import { useMids } from "@/lib/marketdata/react";

// Rates between quote currencies, read off live books: what makes BTC/TWD and
// BTC/USDT comparable. Every rate is in USDT; two others meet through it.

/** Books that price a quote in USDT, best first. `inverse`: the book quotes USDT in it. */
const RATE_BOOKS: Readonly<Record<string, readonly { topic: string; inverse: boolean }[]>> = {
  USDC: [
    { topic: "binance:spot:depth:USDCUSDT", inverse: false },
    { topic: "bybit:spot:depth:USDCUSDT", inverse: false },
  ],
  USD: [
    { topic: "coinbase:spot:depth:USDTUSD", inverse: true },
    { topic: "bitfinex:spot:depth:USDTUSD", inverse: true },
  ],
  TWD: [{ topic: "max:spot:depth:USDTTWD", inverse: true }],
};

/** USDT per unit of each quote; a quote without a synced book is left out. */
export type Rates = Readonly<Record<string, number>>;

/** The rate books published for `quotes`. */
export function rateTopics(quotes: Iterable<string>, topics: readonly string[]): string[] {
  const published = new Set(topics);
  return [...new Set(quotes)].flatMap((q) => (RATE_BOOKS[q] ?? []).map((b) => b.topic).filter((t) => published.has(t)));
}

/** Rates out of the books' mids: each quote's first book that has one. */
export function ratesFrom(mids: ReadonlyMap<string, number | undefined>): Rates {
  const rates: Record<string, number> = { USDT: 1 };
  for (const [quote, books] of Object.entries(RATE_BOOKS)) {
    for (const { topic, inverse } of books) {
      const mid = mids.get(topic);
      if (!mid) continue;
      rates[quote] = inverse ? 1 / mid : mid;
      break;
    }
  }
  return rates;
}

/** What one `from` is worth in `to`; undefined while a rate is missing. */
export function rate(rates: Rates, from: string | undefined, to: string | undefined): number | undefined {
  if (from === to) return 1;
  const a = from && rates[from];
  const b = to && rates[to];
  return a && b ? a / b : undefined;
}

/** How to show a market quoted in `from` in `to`. */
export function priceUnit(rates: Rates, from: string | undefined, to: string | undefined): PriceUnit {
  return { quote: to, rate: rate(rates, from, to), dollars: rate(rates, to, "USDT") };
}

/** ` (1 USDT = 33.052 TWD, 1.0005 USD)` for the quotes given, as far as known. */
export function rateNote(rates: Rates, quotes: Iterable<string | undefined>): string {
  const others = [...new Set(quotes)].filter((q): q is string => !!q && q !== "USDT");
  const parts = others.map((q) => (rates[q] ? `${fmt(1 / rates[q], q === "TWD" ? 3 : 5)} ${q}` : `no ${q} rate now`));
  return parts.length ? ` (1 USDT = ${parts.join(", ")})` : "";
}

/** Live rates for `quotes`, from the books among `topics`; re-renders only when one moves. */
export function useRates(quotes: Iterable<string>, topics: readonly string[]): Rates {
  const books = rateTopics(quotes, topics);
  const mids = useMids(books);
  return ratesFrom(new Map(books.map((t, i) => [t, mids[i]])));
}
