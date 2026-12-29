import { decimalsFor, decimalsForMagnitude } from "@/lib/format";
import type { TopicState } from "@/lib/marketdata/client";
import type { KLineSeries } from "@/lib/marketdata/klines";
import { intervalSeconds, parseTopic, type KLine, type Ticker, type Trade } from "@/lib/marketdata/protocol";

/** One symbol on one venue, and the topics published for it. */
export interface Market {
  /** `binance:spot:BTCUSDT` */
  id: string;
  venue: string;
  exchange: string;
  testnet: boolean;
  product: string;
  symbol: string;
  /** Shortest interval first. */
  klines: { interval: string; topic: string }[];
  depth?: string;
  trades?: string;
  /** Rolling 24h statistics. */
  ticker?: string;
}

export interface VenueGroup {
  venue: string;
  label: string;
  markets: Market[];
}

const PRODUCT_LABELS: Record<string, string> = { spot: "SPOT", usdt_futures: "USDT-M" };

export function venueLabel(exchange: string, product: string, testnet: boolean): string {
  const p = PRODUCT_LABELS[product] ?? product.toUpperCase();
  return `${exchange.toUpperCase()}${testnet ? " TESTNET" : ""} · ${p}`;
}

const CHANNELS = new Set(["kline", "depth", "trade", "ticker"]);

/** Groups the service's topics by venue, then symbol. Unknown channels are left out. */
export function groupMarkets(topics: readonly string[]): VenueGroup[] {
  const markets = new Map<string, Market>();
  for (const key of topics) {
    const info = parseTopic(key);
    if (!info || !CHANNELS.has(info.channel)) continue;
    const id = `${info.venue}:${info.symbol}`;
    let market = markets.get(id);
    if (!market) {
      market = {
        id,
        venue: info.venue,
        exchange: info.exchange,
        testnet: info.testnet,
        product: info.product,
        symbol: info.symbol,
        klines: [],
      };
      markets.set(id, market);
    }
    if (info.channel === "depth") market.depth = key;
    else if (info.channel === "trade") market.trades = key;
    else if (info.channel === "ticker") market.ticker = key;
    else if (info.interval) market.klines.push({ interval: info.interval, topic: key });
  }
  const groups = new Map<string, VenueGroup>();
  for (const market of markets.values()) {
    market.klines.sort((a, b) => intervalSeconds(a.interval) - intervalSeconds(b.interval));
    let group = groups.get(market.venue);
    if (!group) {
      group = { venue: market.venue, label: venueLabel(market.exchange, market.product, market.testnet), markets: [] };
      groups.set(market.venue, group);
    }
    group.markets.push(market);
  }
  const productOrder = (p: string) => (p === "spot" ? 0 : 1);
  return [...groups.values()]
    .map((g) => ({ ...g, markets: g.markets.sort((a, b) => a.symbol.localeCompare(b.symbol)) }))
    .sort((a, b) => {
      const [ma, mb] = [a.markets[0]!, b.markets[0]!];
      return (
        ma.exchange.localeCompare(mb.exchange) ||
        Number(ma.testnet) - Number(mb.testnet) ||
        productOrder(ma.product) - productOrder(mb.product) ||
        a.venue.localeCompare(b.venue)
      );
    });
}

/** The first market worth opening: one with klines and a book, else with klines, else any. */
export function defaultMarket(groups: readonly VenueGroup[]): Market | undefined {
  const all = groups.flatMap((g) => g.markets);
  return all.find((m) => m.klines.length && m.depth) ?? all.find((m) => m.klines.length) ?? all[0];
}

/** The same symbol's market on the other product of the same exchange (spot ↔ USDT-M). */
export function counterpart(market: Market, groups: readonly VenueGroup[], product: string): Market | undefined {
  for (const g of groups) {
    for (const m of g.markets) {
      if (m.exchange === market.exchange && m.testnet === market.testnet && m.product === product && m.symbol === market.symbol) return m;
    }
  }
  return undefined;
}

/** Price decimals for a kline series, stable across updates (it looks back over the recent klines). */
export function klineDecimals(klines: readonly KLine[]): number {
  const recent = klines.slice(-50);
  if (!recent.length) return 2;
  const d = decimalsFor(recent.flatMap((k) => [k.open, k.high, k.low, k.close]));
  return d === 0 && Number(recent[recent.length - 1]!.close) < 1 ? decimalsForMagnitude(Number(recent[0]!.close)) : d;
}

export interface Quote {
  last: number;
  /** last / open − 1: over the 24h ticker's window, or over the klines held. */
  change?: number;
  /** When the comparison starts (the window's or the first kline's open time). */
  since?: number;
  /** Where `change` comes from. */
  basis: "24h" | "klines" | "none";
  decimals: number;
}

/** For a market with only a book: the mid, no change. */
export function quoteFromBook(state: TopicState | undefined): Quote | undefined {
  const book = state?.book;
  const mid = book?.mid();
  if (!book || mid === undefined) return undefined;
  const top = book.top(5);
  return { last: mid, basis: "none", decimals: decimalsFor([...top.bids, ...top.asks].map((l) => l.price)) + 1 };
}

/** The topic that prices a market in lists: its 24h ticker, else its shortest kline topic, else its book. */
export function priceTopic(market: Market): string | undefined {
  return market.ticker ?? market.klines[0]?.topic ?? market.depth;
}

export function quoteOf(state: TopicState | undefined): Quote | undefined {
  if (state?.ticker !== undefined) return quoteFromTicker(state.ticker);
  return state?.klines ? quoteFromKlines(state.klines) : quoteFromBook(state);
}

/** Price decimals of a ticker: what its prices use (exchanges pad with zeros). */
export function tickerDecimals(t: Ticker): number {
  const d = decimalsFor([t.open, t.high, t.low, t.last]);
  return d === 0 && Number(t.last) < 1 ? decimalsForMagnitude(Number(t.last)) : d;
}

export function quoteFromTicker(t: Ticker | null | undefined): Quote | undefined {
  if (!t) return undefined;
  const open = Number(t.open);
  const last = Number(t.last);
  return {
    last,
    change: open > 0 ? last / open - 1 : undefined,
    since: t.window_start,
    basis: "24h",
    decimals: tickerDecimals(t),
  };
}

export function quoteFromKlines(series: KLineSeries | undefined): Quote | undefined {
  const last = series?.last;
  const first = series?.first;
  if (!series || !last || !first) return undefined;
  const open = Number(first.open);
  const close = Number(last.close);
  return {
    last: close,
    change: open > 0 ? close / open - 1 : undefined,
    since: first.start_time,
    basis: "klines",
    decimals: klineDecimals(series.list),
  };
}

/**
 * What a panel shows a market's prices and amounts in: its own quote, or
 * another currency at a rate.
 */
export interface PriceUnit {
  /** The currency shown. */
  quote: string | undefined;
  /** What one unit of the market's quote is worth in it; undefined while not known. */
  rate: number | undefined;
  /** What one unit of `quote` is worth in dollars, for the marks set in dollars. */
  dollars: number | undefined;
}

/**
 * `usd` dollars in `quote`: the same number for dollar quotes; others need
 * `dollars`, what one unit is worth, and get a round number (two digits), so a
 * floor does not move with every tick of the rate. Undefined without it.
 */
export function dollarsIn(usd: number, quote: string | undefined, dollars?: number): number | undefined {
  if (quote && USD_QUOTES.has(quote)) return usd;
  return dollars ? Number((usd / dollars).toPrecision(2)) : undefined;
}

/** A large trade is worth at least this much, in USD terms. */
export const LARGE_TRADE_MIN_USD = 10_000;

/** Quotes counted 1:1 as USD for the large-trade floor. */
export const USD_QUOTES = new Set(["USDT", "USDC", "FDUSD", "USD"]);

/**
 * The minimum notional (price × size, in `quote`) of a large trade: 10,000
 * for dollar quotes; others (TWD, BTC, …) need `dollars`, see `dollarsIn`.
 */
export function largeTradeFloor(quote: string | undefined, dollars?: number): number | undefined {
  return dollarsIn(LARGE_TRADE_MIN_USD, quote, dollars);
}

/**
 * The 90th percentile of `values` (the top tenth is at or above it), or
 * Infinity when there are under 10 values or the top tenth does not stand
 * out from the median.
 */
export function topTenthCut(values: readonly number[]): number {
  if (values.length < 10) return Infinity;
  const sorted = [...values].sort((a, b) => a - b);
  const p90 = sorted[Math.floor(sorted.length * 0.9)]!;
  const median = sorted[Math.floor(sorted.length / 2)]!;
  return p90 > median ? p90 : Infinity;
}

/** Consecutive trades at the same millisecond, price, size and side, shown as one row. */
export interface TradeRun {
  /** The first (newest) trade of the run. */
  trade: Trade;
  count: number;
}

/**
 * Collapses runs of identical trades (one order filling against several
 * equal orders, or split fills): same time to the millisecond, price, size
 * and taker side, next to each other in `trades` (newest first).
 */
export function collapseTrades(trades: readonly Trade[]): TradeRun[] {
  const runs: TradeRun[] = [];
  for (const trade of trades) {
    const last = runs[runs.length - 1]?.trade;
    if (
      last &&
      last.time === trade.time &&
      last.price === trade.price &&
      last.quantity === trade.quantity &&
      last.side === trade.side
    ) {
      runs[runs.length - 1]!.count++;
    } else {
      runs.push({ trade, count: 1 });
    }
  }
  return runs;
}

/** An order book level is marked when it holds at least this much, in USD terms. */
export const LARGE_LEVEL_MIN_USD = 20_000;

/** A book level worth less than this, in USD terms, is dust: shown dimmed. */
export const DUST_LEVEL_MAX_USD = 30;

/** The notional (in `quote`) below which a book level is dimmed; see `dollarsIn`. */
export function dustLevelCeiling(quote: string | undefined, dollars?: number): number | undefined {
  return dollarsIn(DUST_LEVEL_MAX_USD, quote, dollars);
}

/** The minimum notional (price × size, in `quote`) of a marked book level; see `dollarsIn`. */
export function largeLevelFloor(quote: string | undefined, dollars?: number): number | undefined {
  return dollarsIn(LARGE_LEVEL_MIN_USD, quote, dollars);
}

/**
 * A run of identical fills (same millisecond, price, size, side) worth at
 * least this much in total, over at least `ICEBERG_MIN_FILLS` fills, is
 * marked as a possible iceberg: a hidden order showing one fixed slice,
 * refilled after each fill, gives exactly that pattern when a taker sweeps it.
 * Several equal resting orders give it too, hence "possible".
 */
export const ICEBERG_MIN_USD = 10_000;
export const ICEBERG_MIN_FILLS = 3;

/** A collapsed run, classified. */
export interface ClassifiedRun extends TradeRun {
  /** price × size × count, in quote. */
  notional: number;
  /** The single trade is large (top tenth of the sample, and over the floor). */
  large: boolean;
  /** Possible iceberg (see `ICEBERG_MIN_USD`). */
  iceberg: boolean;
}

/**
 * Collapses `sample` (newest first) into runs and marks the large trades and
 * possible icebergs. `cut` is the top-tenth notional (Infinity when there is
 * none), `floor` the dollar floor (undefined for other quotes without `dollars`). One rule
 * for the Trades panel and the Large trades panel.
 */
export function classifyTrades(
  sample: readonly Trade[],
  quote: string | undefined,
  dollars?: number,
): { runs: ClassifiedRun[]; cut: number; floor: number | undefined } {
  const notional = (t: Trade) => Number(t.price) * Number(t.quantity);
  const cut = topTenthCut(sample.map(notional));
  const floor = largeTradeFloor(quote, dollars);
  const icebergFloor = dollarsIn(ICEBERG_MIN_USD, quote, dollars);
  const runs = collapseTrades(sample).map((run) => {
    const one = notional(run.trade);
    const total = one * run.count;
    return {
      ...run,
      notional: total,
      large: one >= cut && (floor === undefined || one >= floor),
      iceberg: icebergFloor !== undefined && run.count >= ICEBERG_MIN_FILLS && total >= icebergFloor,
    };
  });
  return { runs, cut, floor };
}

/** One row of a (possibly grouped) book side. */
export interface BookRow {
  /** The row's price: the level's, or its group's edge (bids round down, asks up). */
  p: number;
  /** Base size in the row. */
  q: number;
  /** price × size summed over the row's levels, in quote. */
  notional: number;
  /** Levels merged into the row. */
  levels: number;
}

/**
 * Price steps a book can be grouped by: powers of ten from the venue's tick
 * (`priceDecimals`) up to about 0.2% of the price, so a dozen rows stay
 * within a few percent.
 */
export function groupSteps(priceDecimals: number, price: number | undefined): number[] {
  if (!price || price <= 0) return [];
  const top = Math.floor(Math.log10(price * 0.002));
  const steps: number[] = [];
  for (let k = -priceDecimals; k <= top; k++) steps.push(Number(`1e${k}`));
  return steps.length > 1 ? steps.slice(1) : [];
}

/** Decimals to show a price grouped by `step`. */
export function stepDecimals(step: number): number {
  return Math.max(0, -Math.floor(Math.log10(step) + 1e-9));
}

/**
 * The first `rows` rows of one side (best first), levels merged by `step`
 * (none: each level its own row). Bids group down to the step, asks up, as
 * exchanges do, so a row's price is the worst price in it.
 */
export function groupSide(
  levels: readonly { p: number; q: number }[],
  side: "bid" | "ask",
  step: number | undefined,
  rows: number,
): BookRow[] {
  const out: BookRow[] = [];
  if (!step) {
    for (const l of levels.slice(0, rows)) out.push({ p: l.p, q: l.q, notional: l.p * l.q, levels: 1 });
    return out;
  }
  const edge = (p: number) => {
    const units = p / step;
    const n = side === "bid" ? Math.floor(units + 1e-9) : Math.ceil(units - 1e-9);
    return Number((n * step).toFixed(stepDecimals(step)));
  };
  for (const l of levels) {
    const p = edge(l.p);
    const last = out[out.length - 1];
    if (last && last.p === p) {
      last.q += l.q;
      last.notional += l.p * l.q;
      last.levels++;
    } else {
      if (out.length === rows) break;
      out.push({ p, q: l.q, notional: l.p * l.q, levels: 1 });
    }
  }
  return out;
}
