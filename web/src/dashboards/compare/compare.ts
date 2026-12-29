import type { Market, VenueGroup } from "@/dashboards/markets/markets";
import { splitSymbol } from "@/lib/symbols";

export { splitSymbol, symbolLabel } from "@/lib/symbols";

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

/** Quotes in the order a venue's column prefers them. */
const QUOTE_ORDER = ["USDT", "USDC", "USD", "TWD"];
const quoteRank = (quote: string | undefined) => (quote && QUOTE_ORDER.includes(quote) ? QUOTE_ORDER.indexOf(quote) : QUOTE_ORDER.length);

/** Coins every selected venue trades, against any quote (majors first). */
export function commonCoins(venues: readonly VenueGroup[], selected: readonly string[]): string[] {
  const chosen = venues.filter((g) => selected.includes(g.venue));
  if (chosen.length === 0) return [];
  const coins = chosen.map((g) => new Set(g.markets.map((m) => splitSymbol(m.symbol)[0])));
  return [...coins[0]!].filter((c) => coins.every((set) => set.has(c))).sort(symbolOrder);
}

/** A venue's markets for a coin, preferred quote first. */
export function coinMarkets(group: VenueGroup, coin: string): Market[] {
  const quote = (m: Market) => splitSymbol(m.symbol)[1];
  return group.markets
    .filter((m) => splitSymbol(m.symbol)[0] === coin)
    .sort((a, b) => quoteRank(quote(a)) - quoteRank(quote(b)) || a.symbol.localeCompare(b.symbol));
}

/** The market shown for a venue: the picked quote's, else (not traded, not picked) the preferred one. */
export function pickMarket(markets: readonly Market[], quote: string | undefined): Market | undefined {
  return markets.find((m) => splitSymbol(m.symbol)[1] === quote) ?? markets[0];
}

/** Quotes picked per venue, as written in the URL: `max:spot:TWD,kraken:spot:USDC`. */
export function parseQuotes(text: string): Map<string, string> {
  const picks = new Map<string, string>();
  for (const part of text.split(",")) {
    const at = part.lastIndexOf(":");
    if (at > 0 && at < part.length - 1) picks.set(part.slice(0, at), part.slice(at + 1));
  }
  return picks;
}

export function formatQuotes(picks: ReadonlyMap<string, string>): string {
  return [...picks].map(([venue, quote]) => `${venue}:${quote}`).join(",");
}

const MAJORS = ["BTC", "ETH", "XRP", "SOL"];
/** Majors first, then by name. */
export function symbolOrder(a: string, b: string): number {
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
 * Cross-venue summary, of quotes in one currency: who bids highest and asks lowest, and how far each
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
