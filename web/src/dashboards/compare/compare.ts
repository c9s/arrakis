import type { Market, VenueGroup } from "@/dashboards/markets/markets";

/** Venues shown first, when the service publishes them. */
export const DEFAULT_VENUES = ["binance:spot", "kraken:spot", "max:spot"] as const;

/** Markets the comparison can show: an order book or trades. */
function comparable(m: Market): boolean {
  return !!m.depth || !!m.trades;
}

/** Venues with something to compare, in the service's grouping order. */
export function compareVenues(groups: readonly VenueGroup[]): VenueGroup[] {
  return groups
    .map((g) => ({ ...g, markets: g.markets.filter(comparable) }))
    .filter((g) => g.markets.length > 0);
}

/** The default selection: the default venues that exist, else the first three. */
export function defaultVenues(venues: readonly VenueGroup[]): string[] {
  const present = DEFAULT_VENUES.filter((v) => venues.some((g) => g.venue === v));
  return present.length > 0 ? [...present] : venues.slice(0, 3).map((g) => g.venue);
}

/** Symbols every selected venue publishes, sorted (majors first). */
export function commonSymbols(venues: readonly VenueGroup[], selected: readonly string[]): string[] {
  const chosen = venues.filter((g) => selected.includes(g.venue));
  if (chosen.length === 0) return [];
  let common = new Set(chosen[0]!.markets.map((m) => m.symbol));
  for (const g of chosen.slice(1)) {
    const symbols = new Set(g.markets.map((m) => m.symbol));
    common = new Set([...common].filter((s) => symbols.has(s)));
  }
  return [...common].sort(symbolOrder);
}

const MAJORS = ["BTC", "ETH", "XRP", "SOL"];
const QUOTES = ["USDT", "USDC", "FDUSD", "USD", "TWD", "EUR", "BTC", "ETH"];

/** `BTCUSDT` -> `["BTC", "USDT"]`; unknown quotes leave the symbol whole. */
export function splitSymbol(symbol: string): [string, string | undefined] {
  const quote = QUOTES.filter((q) => symbol.endsWith(q) && symbol.length > q.length).sort(
    (a, b) => b.length - a.length,
  )[0];
  return quote ? [symbol.slice(0, -quote.length), quote] : [symbol, undefined];
}

/** `BTC/USDT`. */
export function symbolLabel(symbol: string): string {
  const [base, quote] = splitSymbol(symbol);
  return quote ? `${base}/${quote}` : symbol;
}

function symbolOrder(a: string, b: string): number {
  const rank = (s: string) => {
    const i = MAJORS.indexOf(splitSymbol(s)[0]);
    return i === -1 ? MAJORS.length : i;
  };
  return rank(a) - rank(b) || a.localeCompare(b);
}

export interface VenueQuote {
  venue: string;
  bid?: number;
  ask?: number;
}

export interface QuoteRow extends VenueQuote {
  mid?: number;
  spreadBp?: number;
  /** Mid minus the average mid of all venues with one, in basis points. */
  vsAverageBp?: number;
  bestBid: boolean;
  bestAsk: boolean;
}

/**
 * Cross-venue summary: who bids highest and asks lowest, and how far each
 * mid is from the average. `crossed` when the best bid is above the best
 * ask (on another venue).
 */
export function compareQuotes(quotes: readonly VenueQuote[]): { rows: QuoteRow[]; crossed: boolean } {
  const mids = quotes.map((q) => (q.bid !== undefined && q.ask !== undefined ? (q.bid + q.ask) / 2 : undefined));
  const known = mids.filter((m): m is number => m !== undefined);
  const average = known.length > 0 ? known.reduce((a, b) => a + b, 0) / known.length : undefined;
  const bids = quotes.map((q) => q.bid).filter((b): b is number => b !== undefined);
  const asks = quotes.map((q) => q.ask).filter((a): a is number => a !== undefined);
  const maxBid = bids.length > 1 ? Math.max(...bids) : undefined;
  const minAsk = asks.length > 1 ? Math.min(...asks) : undefined;
  const rows = quotes.map((q, i) => {
    const mid = mids[i];
    return {
      ...q,
      mid,
      spreadBp: mid && q.bid !== undefined && q.ask !== undefined ? ((q.ask - q.bid) / mid) * 1e4 : undefined,
      vsAverageBp: mid !== undefined && average ? ((mid - average) / average) * 1e4 : undefined,
      bestBid: maxBid !== undefined && q.bid === maxBid,
      bestAsk: minAsk !== undefined && q.ask === minAsk,
    };
  });
  return { rows, crossed: maxBid !== undefined && minAsk !== undefined && maxBid > minAsk };
}
